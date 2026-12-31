use super::*;

/// How a scripted seek answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Seeks {
    /// The call fails, so every partition waits for the next seek.
    Refuse,
    /// Every partition is accepted.
    Accept,
    /// Every partition fails for good and reads from its commit.
    Fail,
    /// The partitions of this topic are refused, and the rest accepted.
    RefuseOnly(&'static str),
}

/// A seek answering as `mode` says, counting its calls.
fn scripted(
    mode: &Arc<std::sync::Mutex<Seeks>>,
    calls: &Arc<AtomicUsize>,
) -> crate::epoch::SeekWith {
    let (mode, calls) = (Arc::clone(mode), Arc::clone(calls));
    Box::new(move |list, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        match *mode.lock().unwrap() {
            Seeks::Refuse => Err(rdkafka::error::KafkaError::Seek("refused".to_owned())),
            Seeks::Accept => Ok(list),
            Seeks::Fail => Ok(answered(list, |_| {
                Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION)
            })),
            Seeks::RefuseOnly(topic) => Ok(answered(list, |t| {
                (t == topic).then_some(RDKafkaRespErr::RD_KAFKA_RESP_ERR__STATE)
            })),
        }
    })
}

/// `list` with each element whose topic `error` maps to an error marked
/// with it.
fn answered(
    mut list: TopicPartitionList,
    error: impl Fn(&str) -> Option<RDKafkaRespErr>,
) -> TopicPartitionList {
    mark_errors(&mut list, |topic, _| error(topic));
    list
}

/// The retry topic's partition.
fn retry() -> Tp {
    Tp::new(&Arc::from("units-retry"), 0)
}

/// A cluster with five units on the work topic, the group's commit at 2
/// with the leader's epoch, and one message on the retry topic, which
/// has no commit and starts after a ListOffsets round trip, so the work
/// partition is fetched first unless it is paused.
fn committed_within_the_log(group: &str) -> MockKafka {
    let cluster = cluster_with(5);
    let brokers = cluster.bootstrap_servers();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    producer
        .send(BaseRecord::<[u8], [u8]>::to("units-retry").payload(b"body"))
        .unwrap();
    producer.flush(Duration::from_secs(30)).unwrap();
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(2))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    cluster
}

/// Whether `tp` has delivered anything under its assignment.
fn delivered(d: &Driver, tp: &Tp) -> bool {
    d.core.lock().tracker.commit_point(tp).is_some()
}

fn push_intent(d: &Driver, intent: Intent) {
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(intent);
}

/// The warnings about the committed-offset lookup that `d` logs while it
/// takes an assignment of `partitions`.
fn lookup_warnings(d: &mut Driver, partitions: &[(&str, i32)]) -> Vec<String> {
    let mut tpl = TopicPartitionList::new();
    for (topic, partition) in partitions {
        tpl.add_partition(topic, *partition);
    }
    push_intent(d, Intent::Assign(tpl));
    let mut lines = spate_test::capture_logs(tracing::Level::WARN, || d.serve_intents());
    lines.retain(|l| l.contains("committed offset lookup"));
    lines
}

/// A partition whose committed offset comes back with an error is named in
/// a warning, and the rest of the assignment still starts from its commit.
/// Regression for #3091.
#[test]
fn a_partition_whose_lookup_fails_is_logged() {
    let group = spate_test::unique_name("partition-lookup-error");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let sought = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seeks = Arc::clone(&sought);
    d.seek_with = Some(Box::new(move |list, _| {
        let starts = list.elements();
        let starts = starts.iter().map(|e| (e.partition(), e.offset()));
        seeks.lock().unwrap().extend(starts);
        Ok(list)
    }));
    // The topic has one partition, so the broker answers 99 with an error.
    let lines = lookup_warnings(&mut d, &[("units", 0), ("units", 99)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["lookup failed", "error=", "`units` partition 99"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
    assert_eq!(*sought.lock().unwrap(), [(0, Offset::Offset(2))]);
}

/// A committed-offset lookup the broker refuses whole is one warning
/// naming every partition of the assignment.
#[test]
fn a_lookup_refused_whole_names_every_partition() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("whole-lookup-error");
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let lines = lookup_warnings(&mut d, &[("units", 0), ("units-retry", 0)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in [
        "lookup failed",
        "error=",
        "`units` partition 0; `units-retry` partition 0",
    ] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// With no time left for the committed-offset lookup, none is made, and a
/// warning names the partitions. Regression for #3091.
#[test]
fn a_lookup_with_no_time_left_is_logged() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("no-lookup-time");
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    d.call_bound = Duration::ZERO;
    let lines = lookup_warnings(&mut d, &[("units", 0)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["no time left", "`units` partition 0"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// A partition whose seek to its commit is refused stays paused while the
/// rest of the assignment is read, and a later accepted seek resumes it
/// from its commit.
#[test]
fn a_refused_seek_holds_its_partition_until_one_is_accepted() {
    let group = spate_test::unique_name("refused-seek");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the retry partition delivers", |d| {
        delivered(d, &retry())
    });
    assert!(d.validating.contains(&work()));
    assert!(
        !delivered(&d, &work()),
        "a partition waiting for its seek was read"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    d.validate();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        d.validating.contains(&work()),
        "a refused retry keeps it waiting"
    );

    *mode.lock().unwrap() = Seeks::Accept;
    d.validate();
    assert!(d.validating.is_empty());
    drive(&mut d, "the work partition delivers", |d| {
        delivered(d, &work())
    });
    assert_eq!(d.core.lock().tracker.first_read_below_start(&work()), None);
    assert_eq!(position(&d), Offset::Offset(5));
}

/// A seek refused for one partition holds that partition alone: a
/// partition with the same number on another topic is accepted, at the
/// assignment and on a retry.
#[test]
fn a_seek_refused_for_one_partition_holds_that_partition_alone() {
    for at_assignment in [true, false] {
        let group = spate_test::unique_name("one-refused");
        let cluster = committed_within_the_log(&group);
        let start: BaseConsumer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", &group)
            .build()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("units-retry", 0, Offset::Offset(1))
            .unwrap();
        start.commit(&tpl, CommitMode::Sync).unwrap();
        let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
        let first = if at_assignment {
            Seeks::RefuseOnly("units")
        } else {
            Seeks::Refuse
        };
        let mode = Arc::new(std::sync::Mutex::new(first));
        let calls = Arc::new(AtomicUsize::new(0));
        d.seek_with = Some(scripted(&mode, &calls));
        let seen = Arc::clone(&calls);
        drive(&mut d, "the assignment's seek", move |_| {
            seen.load(Ordering::SeqCst) == 1
        });
        if !at_assignment {
            assert!(d.validating.contains(&retry()));
            *mode.lock().unwrap() = Seeks::RefuseOnly("units");
            d.validate();
        }
        assert!(
            d.validating.contains(&work()),
            "at assignment: {at_assignment}"
        );
        assert!(
            !d.validating.contains(&retry()),
            "at assignment: {at_assignment}"
        );
    }
}

/// A partition revoked, or lost to a rebalance error, while its seek is
/// refused is resumed: a pause outlives the assignment, and the next
/// assignment may not seek it.
#[test]
fn a_partition_given_up_while_its_seek_is_refused_is_resumed() {
    for lose in [false, true] {
        let group = spate_test::unique_name("given-up-seek");
        let cluster = committed_within_the_log(&group);
        let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
        let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
        let calls = Arc::new(AtomicUsize::new(0));
        d.seek_with = Some(scripted(&mode, &calls));
        drive(&mut d, "the work partition waits for its seek", |d| {
            d.validating.contains(&work())
        });
        let assigned = d.consumer.assignment().unwrap();
        if lose {
            d.consumer.context().rebalance(
                &d.consumer,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
                &mut TopicPartitionList::new(),
            );
        } else {
            push_intent(&d, Intent::Revoke(assigned.clone()));
        }
        d.serve_intents();
        assert!(d.validating.is_empty(), "lose {lose}");
        // The next assignment's seek fails for good, so nothing pauses
        // the partition again.
        *mode.lock().unwrap() = Seeks::Fail;
        push_intent(&d, Intent::Assign(assigned));
        d.serve_intents();
        assert!(d.validating.is_empty(), "lose {lose}");
        drive(&mut d, "the work partition delivers", |d| {
            delivered(d, &work())
        });
    }
}

/// A first delivery below the committed offset the assignment started at
/// is logged once, naming the partition and both offsets: here the
/// commit is above the log's end, and the partition is read from its log
/// start.
#[test]
fn a_first_delivery_below_the_commit_is_logged() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("first-below");
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(10))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        drive(&mut d, "the work partition delivers", |d| {
            delivered(d, &work())
        });
    });
    assert!(
        d.validating.is_empty(),
        "a commit above the end is not sought"
    );
    let logged: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("first record is below its committed offset"))
        .collect();
    assert_eq!(logged.len(), 1, "{lines:#?}");
    assert!(logged[0].contains(r#"topic="units""#), "{}", logged[0]);
    assert!(logged[0].contains("partition=0"), "{}", logged[0]);
    assert!(logged[0].contains("committed=10"), "{}", logged[0]);
    assert!(logged[0].contains("first=0"), "{}", logged[0]);
}

/// A partition whose seek is accepted while the feed is stopping stays
/// paused, as every partition the stop pauses.
#[test]
fn a_seek_accepted_while_stopping_leaves_the_partition_paused() {
    let group = spate_test::unique_name("accepted-stopping");
    let cluster = committed_within_the_log(&group);
    let (_, core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    core.lock().stopping = true;
    *mode.lock().unwrap() = Seeks::Accept;
    d.validate();
    assert!(d.validating.is_empty());
    assert!(d.paused.contains(&work()));
}

/// [`parts_for`] with librdkafka's `topic` debug lines on. They reach the
/// thread that polls, here the test's.
fn parts_logging_topics(brokers: &str, group: &str) -> (Arc<Core>, Producer, Driver) {
    let config =
        Trusted::from_section(&section_with(group, "    debug: topic\n"), brokers).unwrap();
    crate::feed::parts(&config, TWO, SyncClock::system()).unwrap()
}

/// The op versions librdkafka logged for `op` on `partition`, such as
/// `Pause units [0] (v2)`, in log order.
fn op_versions(lines: &[String], op: &str, partition: &str) -> Vec<u32> {
    let needle = format!("{op} {partition}");
    lines
        .iter()
        .filter(|l| l.contains("librdkafka") && l.contains(&needle))
        .filter_map(|l| {
            let start = l.rfind("(v")? + 2;
            let len = l[start..].find(')')?;
            l[start..start + len].parse().ok()
        })
        .collect()
}

/// Whether `partition`'s first pause is ordered before its fetch start.
fn paused_before_fetch_start(lines: &[String], partition: &str) -> bool {
    let start = op_versions(lines, "Start consuming", partition);
    let pause = op_versions(lines, "Pause", partition);
    matches!((pause.first(), start.first()), (Some(p), Some(s)) if p < s)
}

/// A feed that is stopping when it accepts an assignment pauses every
/// partition before its fetch starts, and keeps a partition paused after
/// its seek is accepted. Regression for the feed's form of #2427.
#[test]
fn a_held_assignment_pauses_every_partition_before_its_fetch_starts() {
    let group = spate_test::unique_name("held-assignment");
    let cluster = committed_within_the_log(&group);
    let (core, _producer, mut d) = parts_logging_topics(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    core.lock().stopping = true;
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        drive(&mut d, "the work partition is sought", |_| {
            calls.load(Ordering::SeqCst) == 1
        });
        assert!(d.validating.is_empty());
        assert!(d.paused.contains(&work()) && d.paused.contains(&retry()));
        // Held paused, the work partition is fetched no earlier than the
        // retry partition: one broker serves both, one fetch at a time.
        d.consumer.resume(&tpl_of(&[retry()])).unwrap();
        drive(
            &mut d,
            "the retry partition delivers and the queue drains",
            |d| delivered(d, &retry()) && crate::client::queued_events(&d.consumer) == 0,
        );
        assert!(!delivered(&d, &work()));
    });
    for partition in ["units [0]", "units-retry [0]"] {
        assert!(
            paused_before_fetch_start(&lines, partition),
            "{partition}: starts {:?}, pauses {:?}",
            op_versions(&lines, "Start consuming", partition),
            op_versions(&lines, "Pause", partition)
        );
    }
}

/// A feed that is not held pauses only the partition it seeks before the
/// partition's fetch starts. A pause of the retry partition, which waits
/// on its listed start, would cost it a retry.
#[test]
fn an_assignment_pauses_only_the_partitions_it_seeks() {
    let group = spate_test::unique_name("unheld-assignment");
    let cluster = committed_within_the_log(&group);
    let (_core, _producer, mut d) = parts_logging_topics(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        drive(&mut d, "both partitions deliver", |d| {
            delivered(d, &work()) && delivered(d, &retry())
        });
    });
    assert!(
        paused_before_fetch_start(&lines, "units [0]"),
        "starts {:?}, pauses {:?}",
        op_versions(&lines, "Start consuming", "units [0]"),
        op_versions(&lines, "Pause", "units [0]")
    );
    assert_eq!(
        op_versions(&lines, "Pause", "units-retry [0]"),
        Vec::<u32>::new()
    );
}

/// Backpressure that resumes the partitions it paused
/// leaves a partition waiting for its seek paused, so it reads nothing
/// from its commit unchecked.
#[test]
fn backpressure_leaves_a_partition_waiting_for_its_seek_paused() {
    let group = spate_test::unique_name("refused-backpressure");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the retry partition delivers", |d| {
        delivered(d, &retry())
    });
    assert!(d.validating.contains(&work()));
    // Backpressure had paused the work partition as well, and the ready
    // queue has drained, so it resumes what it paused.
    d.paused.insert(work());
    d.backpressure();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .unwrap();
    producer
        .send(BaseRecord::<[u8], [u8]>::to("units-retry").payload(b"body"))
        .unwrap();
    producer.flush(Duration::from_secs(30)).unwrap();
    drive(&mut d, "the retry partition reads its second unit", |d| {
        read_position(&d.consumer, &mut tpl_of(&[retry()])).0 == Offset::Offset(2)
            || delivered(d, &work())
    });
    assert!(
        !delivered(&d, &work()),
        "a partition waiting for its seek was read"
    );
    assert!(d.validating.contains(&work()));
}

/// A partition whose seek keeps being refused is reported once, when the
/// refusals reach the threshold.
#[test]
fn a_seek_refused_again_and_again_is_reported_once() {
    let group = spate_test::unique_name("refused-report");
    let cluster = committed_within_the_log(&group);
    let clock = TestClock::frozen();
    let (_, _core, _producer, mut d) = parts_on(
        &cluster.bootstrap_servers(),
        &group,
        SyncClock::new(Arc::clone(&clock) as spate_core::clock::SharedClock),
    );
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    d.validating = crate::epoch::Validating::new(Duration::from_secs(3));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    let mut reports = Vec::new();
    for _ in 0..5 {
        clock.advance(Duration::from_secs(1));
        let lines = spate_test::capture_logs(tracing::Level::WARN, || d.validate());
        reports.push(
            lines
                .iter()
                .filter(|l| l.contains("keeps refusing the seek"))
                .cloned()
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    let counts: Vec<usize> = reports.iter().map(Vec::len).collect();
    assert_eq!(counts, [0, 0, 1, 0, 0], "{reports:#?}");
    let reported = &reports[2];
    assert!(reported[0].contains("partition=0"), "{}", reported[0]);
}

/// The end read and the seek of an assignment share the committed read's
/// bound: once the end read has spent it, no seek is sent and the
/// partition waits for the next one.
#[test]
fn the_seek_gets_what_the_end_read_left() {
    let group = spate_test::unique_name("seek-bound");
    let cluster = committed_within_the_log(&group);
    let clock = TestClock::frozen();
    let (_, _core, _producer, mut d) = parts_on(
        &cluster.bootstrap_servers(),
        &group,
        SyncClock::new(Arc::clone(&clock) as spate_core::clock::SharedClock),
    );
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    let bound = d.call_bound;
    d.on_call = Some(Box::new(move |wait| {
        if matches!(wait, Wait::Ends(_)) {
            clock.advance(bound);
        }
    }));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0, "a seek with no time left");
    let calls_made: Vec<Wait> = waits(&d)
        .into_iter()
        .filter(|w| matches!(w, Wait::Ends(_) | Wait::Seek(_)))
        .collect();
    assert_eq!(calls_made, [Wait::Ends(bound)]);
}
