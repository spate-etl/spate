use super::*;

/// A feed over work partition 0, holding [`Outage::UNITS`] units keyed
/// `u0`, `u1`, …, whose attempt partition 1 leads on broker 2, down since
/// before the feed connected. Everything else leads on broker 1.
///
/// [`Outage::with`] builds others, attempt partition `k` leading on
/// broker `k + 1`.
struct Outage {
    feed: KafkaFeed,
    cluster: MockKafka,
    brokers: String,
    group: String,
    /// The ids of the units whose attempt records go to each attempt
    /// partition.
    on: Vec<BTreeSet<String>>,
    _io: tokio::runtime::Runtime,
}

impl Outage {
    const UNITS: usize = 4 * READY_CAPACITY;

    fn new(name: &str) -> Outage {
        Outage::with(name, 2, |cluster| cluster.broker_down(2).unwrap(), |_| {})
    }

    /// The outage's cluster and units over `partitions` attempt
    /// partitions, with `before` run on the cluster in place of downing
    /// broker 2, and `config` on the feed's config.
    fn with(
        name: &str,
        partitions: i32,
        before: impl FnOnce(&MockKafka),
        config: impl FnOnce(&mut crate::KafkaFeedConfig),
    ) -> Outage {
        let cluster = MockKafka::with_brokers(partitions);
        for topic in ["units", "units-retry", "units-dead"] {
            cluster.create_topic(topic, 1, 1).unwrap();
            cluster.partition_leader(topic, 0, Some(1)).unwrap();
        }
        cluster.create_topic(ATTEMPTS, partitions, 1).unwrap();
        for partition in 0..partitions {
            cluster
                .partition_leader(ATTEMPTS, partition, Some(partition + 1))
                .unwrap();
        }
        let brokers = cluster.bootstrap_servers();
        let group = spate_test::unique_name(name);
        cluster
            .coordinator(rdkafka::mocking::MockCoordinator::Group(group.clone()), 1)
            .unwrap();
        let producer: BaseProducer = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        for i in 0..Self::UNITS {
            let key = format!("u{i}");
            producer
                .send(
                    BaseRecord::to("units")
                        .partition(0)
                        .key(key.as_bytes())
                        .payload(b"body"),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        before(&cluster);
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut feed_config = crate::KafkaFeedConfig::from_section(&section(&group)).unwrap();
        config(&mut feed_config);
        let feed = KafkaFeed::connect_with(
            feed_config,
            crate::KafkaStoreConfig::new(&brokers),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            Scope::Existence,
            CONNECT_BOUND,
            SyncClock::system(),
        )
        .unwrap();
        let mut on = vec![BTreeSet::new(); usize::try_from(partitions).unwrap()];
        for offset in 0..i64::try_from(Self::UNITS).unwrap() {
            let partition = attempt_partition(&feed.core, &identity(&feed.core, offset));
            on[usize::try_from(partition).unwrap()].insert(format!("u{offset}"));
        }
        Outage {
            feed,
            cluster,
            brokers,
            group,
            on,
            _io: io,
        }
    }

    /// Receive and acknowledge until every unit of `want` was read, each
    /// delivery's count recorded under its unit's id in `read`. Prints,
    /// on a hang, the units of `want` read, out of how many, and what the
    /// feed holds for the reader.
    fn read_until(
        &self,
        what: &str,
        want: &BTreeSet<String>,
        read: &mut BTreeMap<String, Vec<u32>>,
    ) {
        spate_test::wait_for_value(
            HANG,
            what,
            || {
                for delivery in self.feed.receive(64).unwrap_or_default() {
                    read.entry(delivery.unit.id)
                        .or_default()
                        .push(delivery.deliveries);
                    self.feed.acknowledge(delivery.receipt).unwrap();
                }
                (
                    want.iter().filter(|id| read.contains_key(*id)).count(),
                    want.len(),
                    self.feed.core.lock().held_for_reader(),
                )
            },
            |&(n, of, _)| n == of,
        );
    }
}

/// Units whose attempt partition answers keep reaching the reader while
/// another attempt partition cannot be read, past the buffer's 128.
/// Repro for #1258.
#[test]
fn an_unreadable_attempt_partition_leaves_the_others_reading() {
    let outage = Outage::new("unreadable-attempt");
    outage.read_until(
        "every unit on attempt partition 0 reaches the reader",
        &outage.on[0],
        &mut BTreeMap::new(),
    );
}

/// Pins that units parked for two attempt partitions return as each
/// partition does: those of the partition that returns first reach the
/// reader while the other is still down, and none is lost or counted
/// twice.
#[test]
fn parked_units_return_as_each_attempt_partition_does() {
    let outage = Outage::with(
        "parked-two-partitions",
        3,
        |cluster| {
            cluster.broker_down(2).unwrap();
            cluster.broker_down(3).unwrap();
        },
        |_| {},
    );
    let mut read = BTreeMap::new();
    outage.read_until("the units on attempt partition 0", &outage.on[0], &mut read);
    outage.cluster.broker_up(2).unwrap();
    outage.read_until("the units on attempt partition 1", &outage.on[1], &mut read);
    let early: Vec<&String> = outage.on[2]
        .iter()
        .filter(|id| read.contains_key(*id))
        .collect();
    assert!(
        early.is_empty(),
        "read with their partition down: {early:?}"
    );
    outage.cluster.broker_up(3).unwrap();
    let all: BTreeSet<String> = outage.on.iter().flatten().cloned().collect();
    outage.read_until("every unit", &all, &mut read);
    let again: Vec<_> = read.iter().filter(|(_, counts)| **counts != [1]).collect();
    assert!(again.is_empty(), "read again or counted twice: {again:?}");
}

/// Pins that attempt writes in flight when their partition's broker goes
/// down stop counting against the reader's buffer once they fail and are
/// queued to send again, so units on the other attempt partition keep
/// reaching the reader. Broker 2 holds its Produce replies until more
/// than half the buffer of writes to attempt partition 1 are in flight,
/// then goes down.
#[test]
fn attempt_writes_stuck_in_an_outage_leave_the_others_reading() {
    let outage = Outage::with(
        "stuck-attempt-writes",
        2,
        |cluster| {
            // The idempotent producer keeps up to five requests in flight
            // to a broker.
            for _ in 0..5 {
                cluster.hold_next_reply(2, RDKafkaApiKey::Produce, HANG);
            }
        },
        |config| config.delivery_timeout = Duration::from_secs(3),
    );
    let mut read = BTreeMap::new();
    wait_until(
        HANG,
        "more than half the buffer of writes are in flight",
        || {
            for delivery in outage.feed.receive(64).unwrap_or_default() {
                read.insert(delivery.unit.id, vec![delivery.deliveries]);
                outage.feed.acknowledge(delivery.receipt).unwrap();
            }
            // Writes to attempt partition 0 confirm at once, so past the
            // first buffer's worth of reads almost every write in flight is
            // to partition 1. The margin covers the rest.
            let in_flight = usize::try_from(outage.feed.producer.in_flight_count()).unwrap();
            let past_first = outage.on[0]
                .iter()
                .filter(|id| read.contains_key(*id))
                .count()
                > READY_CAPACITY * 3 / 4;
            past_first && in_flight > READY_CAPACITY / 2 + 8
        },
    );
    outage.cluster.broker_down(2).unwrap();
    outage.read_until(
        "every unit on attempt partition 0",
        &outage.on[0],
        &mut read,
    );
}

/// Pins that every unit parked while its attempt partition could not be
/// read reaches the reader once that partition returns, exactly once and
/// counted as its first delivery, that no refetch job took more than half
/// the buffer or started with the buffer full, and that the group's
/// commit then passes the last unit.
#[test]
fn parked_units_reach_the_reader_once_their_attempt_partition_returns() {
    let outage = Outage::new("parked-returns");
    let mut read = BTreeMap::new();
    outage.read_until("the units on attempt partition 0", &outage.on[0], &mut read);
    assert!(
        !outage.feed.core.lock().parked.is_empty(),
        "nothing was parked"
    );
    outage.cluster.broker_up(2).unwrap();
    let all: BTreeSet<String> = outage.on.iter().flatten().cloned().collect();
    outage.read_until("every unit", &all, &mut read);
    let again: Vec<_> = read.iter().filter(|(_, counts)| **counts != [1]).collect();
    assert!(again.is_empty(), "read again or counted twice: {again:?}");
    let st = outage.feed.core.lock();
    assert!(st.parked.is_empty());
    assert!(!st.refetch_jobs.is_empty(), "no refetch job ran");
    for &(units, held) in &st.refetch_jobs {
        assert!(units <= JOB_UNITS, "{:?}", st.refetch_jobs);
        assert!(held < READY_CAPACITY, "{:?}", st.refetch_jobs);
    }
    drop(st);
    let last = i64::try_from(Outage::UNITS).unwrap();
    wait_until(HANG, "the group commits past the last unit", || {
        committed(&outage.brokers, &outage.group) == Some(last)
    });
}

/// Pins that the gate parks the units of an attempt partition it cannot
/// read only once they fill the reader's buffer, that a parked unit keeps
/// its offset unfinished, and that parking is logged with the partition
/// and the count.
#[test]
fn the_gate_parks_unread_units_only_once_the_buffer_is_full() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-when-full", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, READY_CAPACITY);
    gate_units(&core, &offsets[..READY_CAPACITY - 1]);
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (READY_CAPACITY - 1, 0));
    }
    gate_units(&core, &offsets[READY_CAPACITY - 1..]);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || gate.run_pass());
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (0, READY_CAPACITY));
        assert_eq!(st.held_for_reader(), 0);
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(offsets[0]));
    }
    let parked: Vec<&String> = lines.iter().filter(|l| l.contains("parked them")).collect();
    assert_eq!(parked.len(), 1, "{lines:?}");
    for field in ["partition=1", &format!("units={READY_CAPACITY}")] {
        assert!(parked[0].contains(field), "{field} in {}", parked[0]);
    }
}

/// Pins that the buffer stays full from the moment it reaches its size
/// until it is down to half, as the consumer stays paused: units of an
/// unreadable attempt partition that hold it above half park, though
/// they are fewer than the buffer's size.
#[test]
fn the_gate_parks_while_the_buffer_has_not_drained_to_half() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-until-half", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let above_half = READY_CAPACITY / 2 + 1;
    {
        let mut st = core.lock();
        st.admitting = READY_CAPACITY;
        assert!(st.buffer_full());
        st.admitting = above_half;
        assert!(st.buffer_full(), "the buffer emptied before half");
        st.admitting = 0;
    }
    gate_units(&core, &offsets_on(&core, 1, above_half));
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (0, above_half));
    }
    let mut st = core.lock();
    st.admitting = READY_CAPACITY / 2;
    assert!(!st.buffer_full());
    st.admitting = READY_CAPACITY - 1;
    assert!(!st.buffer_full(), "the buffer filled before its size");
}

/// Pins that a pass over more attempt partitions than a message names
/// lists them up to the cap and puts back the units of every one: the
/// failed reads share one reason, and so do the partitions a pass at its
/// bound did not read.
#[test]
fn a_pass_names_unread_partitions_up_to_the_cap() {
    const PARTITIONS: std::num::NonZeroU32 = std::num::NonZeroU32::new(65).unwrap();
    for (bound, starts) in [
        (Duration::from_secs(3600), "reading the watermarks of"),
        (
            Duration::ZERO,
            "the pass reached its bound of 0ns before reading",
        ),
    ] {
        let cluster = cluster_of(65);
        let group = spate_test::unique_name("capped-unread");
        let config = Trusted::from_section(&section(&group), &cluster.bootstrap_servers()).unwrap();
        let core = Arc::new(Core::new(&config, PARTITIONS, SyncClock::system()));
        core.lock().tracker.assign([tp(0)]);
        for partition in 0..65 {
            cluster.partition_leader(ATTEMPTS, partition, None).unwrap();
        }
        let gate = gate_over(&cluster, &config, &core, bound);
        let mut offsets: Vec<i64> = (0..65).map(|p| offset_on(&core, p)).collect();
        offsets.sort_unstable();
        gate_units(&core, &offsets);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || gate.run_pass());
        let back: Vec<&String> = lines.iter().filter(|l| l.contains("tried again")).collect();
        assert_eq!(back.len(), 1, "{lines:#?}");
        assert!(back[0].contains("units=65"), "{}", back[0]);
        assert_eq!(back[0].matches(starts).count(), 1, "{}", back[0]);
        assert!(
            back[0].contains("`units-attempts` partitions 0, 1, 2, "),
            "{}",
            back[0]
        );
        assert!(back[0].contains(", 63 and 1 more"), "{}", back[0]);
        assert_eq!(core.lock().gating.len(), 65, "after a bound of {bound:?}");
    }
}

/// Pins that units the pass reached its bound before reading stay at the
/// gate with a full buffer: only a failed read parks.
#[test]
fn units_a_pass_did_not_reach_are_not_parked() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "late-not-parked", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::ZERO);
    gate_units(&core, &offsets_on(&core, 1, READY_CAPACITY));
    gate.run_pass();
    let st = core.lock();
    assert_eq!((st.gating.len(), st.parked.len()), (READY_CAPACITY, 0));
}

/// Pins that the gate parks no more than its capacity: past it, the
/// units of an unreadable attempt partition count against the buffer
/// again, so the consumer pauses as it did before parking (CWE-770).
#[test]
fn the_gate_parks_no_more_than_its_capacity() {
    const CAPACITY: usize = 100;
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-capacity", SyncClock::system());
    let core = Arc::new(core.with_parked_capacity(CAPACITY));
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, CAPACITY + READY_CAPACITY);
    gate_units(&core, &offsets[..READY_CAPACITY]);
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!(st.parked.len(), CAPACITY);
        assert_eq!(st.gating.len(), READY_CAPACITY - CAPACITY);
    }
    gate_units(&core, &offsets[READY_CAPACITY..]);
    gate.run_pass();
    let st = core.lock();
    assert_eq!(st.parked.len(), CAPACITY);
    assert_eq!(st.held_for_reader(), READY_CAPACITY);
}

/// Pins that a pass with parked units admits the units it can read, and
/// then reads the parked units' attempt partition: a failed read leaves
/// them waiting, and a read once the leader returns makes them due, with
/// no unit at the gate.
#[test]
fn a_pass_admits_what_it_reads_then_probes_the_parked_partition() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "probe", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    gate_units(&core, &offsets_on(&core, 1, READY_CAPACITY));
    gate.run_pass();
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    gate_units(&core, &[offset_on(&core, 0)]);
    let reads = core.gate_reads.load(Ordering::SeqCst);
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    assert!(
        core.gate_reads.load(Ordering::SeqCst) > reads + 1,
        "partition 1 was probed"
    );
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    wait_until(HANG, "the parked units are due", || {
        gate.run_pass();
        core.lock().parked.waiting().is_empty()
    });
    let st = core.lock();
    assert_eq!(st.parked.len(), READY_CAPACITY);
    assert!(st.parked.job(core.clock().now(), usize::MAX).is_some());
}

/// Pins that a gate on the tests' step waits for a watermark reply slower
/// than that step. With the buffer full, a read that failed at the step
/// would park its units, and no refetch thread runs here to bring them
/// back.
#[test]
fn a_watermark_reply_slower_than_the_step_parks_nothing() {
    let units = 2 * READY_CAPACITY;
    let cluster = cluster_with(units);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("slow-watermark");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    // Every reply from here on takes longer than the gate's step.
    cluster
        .broker_round_trip_time(1, Duration::from_millis(50))
        .unwrap();
    let admission = admission(&config, &core, &producer, STEP);
    finish_every_unit(&mut d, &feed, units, i64::try_from(units).unwrap() + 1);
    admission.stop();
}
