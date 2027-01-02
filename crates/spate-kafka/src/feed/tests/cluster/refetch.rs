use super::super::{feed_metric, feed_metrics_ctx};
use super::*;

/// The step [`refetching`] gives the refetch thread.
const REFETCH_STEP: Duration = Duration::from_millis(100);

/// The refetch thread of `core`, not started, with each of `offsets` of
/// work partition 0 parked and due under a receipt of its own.
pub(super) fn refetching(config: &Trusted, core: &Arc<Core>, offsets: &[i64]) -> Refetch {
    let mut st = core.lock();
    for &offset in offsets {
        let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
        let partition = attempt_partition(core, &identity(core, offset));
        st.parked.park(tp(0), offset, receipt, partition);
    }
    st.parked.mark_due(&BTreeSet::from([0, 1]));
    drop(st);
    Refetch::new(config, Arc::clone(core))
        .unwrap()
        .with_step(REFETCH_STEP)
}

/// Pins that a job reads its partition from its lowest due offset and
/// returns each due unit to the gate under the receipt it parked with,
/// and logs the count.
#[test]
fn a_refetch_job_returns_its_units_to_the_gate() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 5]);
    let receipts: Vec<_> = core
        .lock()
        .parked
        .job(core.clock().now(), usize::MAX)
        .unwrap()
        .due
        .into_values()
        .collect();
    let job = refetch.next_job().expect("a job");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || refetch.run_job(job));
    let st = core.lock();
    assert!(st.parked.is_empty());
    let returned: Vec<_> = st
        .gating
        .iter()
        .map(|g| (g.receipt, g.unit.id.clone(), g.identity.clone()))
        .collect();
    assert_eq!(
        returned,
        vec![
            (receipts[0], "u2".to_owned(), identity(&core, 2)),
            (receipts[1], "u5".to_owned(), identity(&core, 5)),
        ]
    );
    assert_eq!(st.refetch_jobs, vec![(2, 0)]);
    let read: Vec<&String> = lines.iter().filter(|l| l.contains("read back")).collect();
    assert_eq!(read.len(), 1, "{lines:?}");
    assert!(read[0].contains("units=2"), "{}", read[0]);
}

/// Pins that no job starts while the reader's buffer is full, and that
/// a job takes at most half the buffer of the lowest due units.
#[test]
fn a_refetch_job_waits_for_room_and_takes_half_the_buffer() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-size", SyncClock::system());
    let core = Arc::new(core);
    let offsets: Vec<i64> = (0..i64::try_from(READY_CAPACITY).unwrap()).collect();
    let mut refetch = refetching(&config, &core, &offsets);
    core.lock().admitting = READY_CAPACITY;
    assert!(
        refetch.next_job().is_none(),
        "a job started with the buffer full"
    );
    core.lock().admitting = READY_CAPACITY / 2 + 1;
    assert!(refetch.next_job().is_none(), "a job started above half");
    core.lock().admitting = READY_CAPACITY / 2;
    let job = refetch.next_job().expect("a job");
    assert_eq!(job.due.len(), JOB_UNITS);
    assert_eq!(
        job.due.keys().copied().collect::<Vec<_>>(),
        offsets[..JOB_UNITS]
    );
}

/// Pins that a job finishes as skipped the due units below the log start
/// the depth thread read, counts and logs them once, lets the commit pass
/// them, and returns the rest.
#[test]
fn a_refetch_job_skips_units_below_the_recorded_log_start() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-skip", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 3, 6]);
    core.lock().log_starts.insert(tp(0), 4);
    let job = refetch.next_job().expect("a job");
    let mut lines = Vec::new();
    let rendered = spate_test::render_metrics(|| {
        core.attach_metrics(feed_metrics_ctx(false));
        lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    });
    let st = core.lock();
    assert!(st.parked.is_empty());
    assert_eq!(
        st.gating
            .iter()
            .map(|g| g.unit.id.as_str())
            .collect::<Vec<_>>(),
        ["u6"]
    );
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(6));
    let skipped: Vec<&String> = lines.iter().filter(|l| l.contains("deleted")).collect();
    assert_eq!(skipped.len(), 1, "{lines:?}");
    for field in ["partition=0", "units=2", "first=2", "last=3", "log_start=4"] {
        assert!(skipped[0].contains(field), "{field} in {}", skipped[0]);
    }
    assert_eq!(
        feed_metric(&rendered, "offsets_skipped_total", &[("topic", "units")]),
        Some(2.0)
    );
}

/// Pins that a log-start read the broker refuses finishes nothing: with
/// no log start recorded either, the job reads its units back. The
/// refusal comes slower than the thread's step, and the read waits for
/// it.
#[test]
fn a_refused_log_start_read_skips_nothing() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-refused", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 64],
    );
    cluster.broker_round_trip_time(1, 3 * REFETCH_STEP).unwrap();
    let job = refetch.next_job().expect("a job");
    let lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
    assert!(
        lines.iter().any(|l| {
            l.contains("failed while reading the log start of `units` partition 0")
                && l.contains("Not leader for partition")
        }),
        "the read was refused: {lines:?}"
    );
    assert!(!lines.iter().any(|l| l.contains("deleted")), "{lines:?}");
    let st = core.lock();
    assert_eq!(
        st.gating
            .iter()
            .map(|g| g.unit.id.as_str())
            .collect::<Vec<_>>(),
        ["u2"]
    );
}

/// Pins that the parked units of an attempt partition that keeps
/// receiving units fall due once it can be read: each pass reads it for
/// its own units, so the probe passes it over.
#[test]
fn parked_units_fall_due_while_their_attempt_partition_has_new_units() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "due-busy", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, READY_CAPACITY + 2000);
    gate_units(&core, &offsets[..READY_CAPACITY]);
    gate.run_pass();
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    let mut next = offsets[READY_CAPACITY..].iter();
    wait_until(HANG, "the parked units fall due", || {
        gate_units(&core, &[*next.next().expect("offsets left")]);
        gate.run_pass();
        core.lock().parked.waiting().is_empty()
    });
}

/// Pins that the refetch thread serves its client between jobs, so the
/// errors librdkafka queues on it are logged with no job to run.
#[test]
fn the_refetch_thread_serves_its_client_between_jobs() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-serve", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[]);
    cluster.broker_down(1).unwrap();
    let capture = spate_test::LogCapture::new();
    capture.during(tracing::Level::WARN, || {
        wait_until(HANG, "the client's error is logged", || {
            assert!(refetch.next_job().is_none());
            capture.lines().iter().any(|l| l.contains("librdkafka"))
        });
    });
}

/// Pins that a job whose partition is revoked returns nothing to the
/// gate: the revocation drops the parked units, and the revocation's
/// commit stays at the first of them (CWE-401, INV-1).
#[test]
fn a_refetch_job_for_a_revoked_partition_returns_nothing() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-revoked", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 5]);
    let job = refetch.next_job().expect("a job");
    let points = {
        let mut st = core.lock();
        let points = st.tracker.revoke(&[tp(0)]);
        st.drop_unowned();
        assert!(st.parked.is_empty(), "the revocation kept parked units");
        points
    };
    assert!(points.iter().all(|(_, p)| p.offset <= 2), "{points:?}");
    refetch.run_job(job);
    let st = core.lock();
    assert!(st.parked.is_empty());
    assert!(st.gating.is_empty());
}

/// Pins that a job that cannot read to its last unit stops at the
/// delivery timeout, leaves the unit parked and due, holds the
/// partition's next job back one commit interval, and warns once until a
/// job of that partition reads to its end.
#[test]
fn a_refetch_job_stops_at_the_delivery_timeout() {
    let cluster = cluster_with(10);
    let clock = FenceClock::frozen();
    let (config, core) = gate_parts(&cluster, "refetch-timeout", SyncClock::new(clock.clone()));
    let core = Arc::new(core);
    // A log-start read with no answer ends at the step, inside the wait
    // below. Its result decides nothing here.
    let mut refetch = refetching(&config, &core, &[100]).with_request_bound(REFETCH_STEP);
    let capture = spate_test::LogCapture::new();
    for _ in 0..2 {
        let job = core
            .lock()
            .parked
            .job(core.clock().now(), JOB_UNITS)
            .expect("a job");
        // The job reads its start, then the time before each poll. The clock
        // moves after the second read, so one poll runs before the timeout.
        clock.advance_after_reads(2, config.delivery_timeout);
        std::thread::scope(|scope| {
            let run = scope.spawn(|| {
                capture.during(tracing::Level::WARN, || refetch.run_job(job));
            });
            wait_until(HANG, "the job ends", || run.is_finished());
        });
        let now = core.clock().now();
        let st = core.lock();
        assert_eq!(st.parked.len(), 1);
        let held = now + COMMIT_INTERVAL - Duration::from_nanos(1);
        assert!(
            st.parked.job(held, JOB_UNITS).is_none(),
            "the next job is not held back"
        );
        assert!(st.parked.job(now + COMMIT_INTERVAL, JOB_UNITS).is_some());
        drop(st);
        clock.advance(COMMIT_INTERVAL);
    }
    let lines = capture.lines();
    let warned = lines
        .iter()
        .filter(|l| l.contains("did not finish"))
        .count();
    assert_eq!(warned, 1, "{lines:?}");
}

/// Pins that the refetch thread hears a stop, and a latch, during a job
/// whose bound is far off, and ends, and that the commit stays at the
/// parked unit (INV-1). The job's log-start read gets no answer and ends
/// at its bound.
#[test]
fn the_refetch_thread_ends_on_a_stop_during_a_job() {
    let mut cluster = cluster_with(10);
    for latch in [false, true] {
        let (config, core) = gate_parts(&cluster, "refetch-stop", SyncClock::system());
        let core = Arc::new(core);
        // The stop lands while the log-start read waits, so the read's
        // bound has to end before the join's wait does.
        cluster.hold_next_reply(1, RDKafkaApiKey::ListOffsets, 2 * HANG);
        let thread = refetching(&config, &core, &[100])
            .with_request_bound(REFETCH_STEP)
            .with_delivery_timeout(Duration::from_secs(3600))
            .spawn()
            .unwrap();
        wait_until(HANG, "a job starts", || {
            !core.lock().refetch_jobs.is_empty()
        });
        if latch {
            core.latch("a test latched the feed");
        } else {
            crate::feed::stop(&core);
        }
        cluster = assert_returns(
            cluster,
            HANG,
            &format!("the refetch thread (latch: {latch})"),
            move || thread.join().unwrap(),
        );
        let st = core.lock();
        assert_eq!(st.parked.len(), 1);
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(100));
    }
}

/// Pins that a latched feed takes no refetch job, though units are due
/// and the buffer has room.
#[test]
fn a_latched_feed_takes_no_refetch_job() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-latched", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    core.latch("a test latched the feed");
    assert!(refetch.next_job().is_none());
    assert!(core.lock().refetch_jobs.is_empty());
}

/// Pins that a job returns no unit whose receipt is no longer held,
/// though it is still parked: its partition was given up and the parked
/// set not yet cleaned.
#[test]
fn a_refetch_job_returns_no_unit_whose_receipt_was_released() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-released", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    let job = refetch.next_job().expect("a job");
    core.lock().tracker.revoke(&[tp(0)]);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || refetch.run_job(job));
    let st = core.lock();
    assert!(
        st.gating.is_empty(),
        "a unit came back under a released receipt"
    );
    assert!(st.parked.is_empty());
    assert!(!lines.iter().any(|l| l.contains("read back")), "{lines:?}");
}

/// Pins that a unit below the log start whose receipt is no longer held
/// is neither counted nor logged as skipped: its partition was given up,
/// and its next owner reads it.
#[test]
fn a_released_unit_below_the_log_start_is_not_counted_as_skipped() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-released-skip", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    core.lock().log_starts.insert(tp(0), 4);
    let job = refetch.next_job().expect("a job");
    core.lock().tracker.revoke(&[tp(0)]);
    let mut lines = Vec::new();
    let rendered = spate_test::render_metrics(|| {
        core.attach_metrics(feed_metrics_ctx(false));
        lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    });
    assert!(!lines.iter().any(|l| l.contains("deleted")), "{lines:?}");
    assert_eq!(
        feed_metric(&rendered, "offsets_skipped_total", &[("topic", "units")]).unwrap_or(0.0),
        0.0
    );
    assert!(core.lock().parked.is_empty());
}

/// Pins that a refetch job finishes as skipped the parked units below
/// the log start a ListOffsets request reads, counts them, and lets the
/// commit pass them: on work partition 0 with records left after them,
/// whose parked unit the job returns, and on partition 1 with none left.
#[test]
fn a_refetch_job_skips_parked_units_deleted_below_the_log_start() {
    let cluster = MockKafka::new();
    cluster.create_topic("units", 2, 1).unwrap();
    let producer = spate_test_support::producer(&cluster.bootstrap_servers()).unwrap();
    let deadline = SystemClock.now() + HANG;
    for partition in 0..2 {
        for i in 0..8 {
            let key = format!("u{i}");
            let record = BaseRecord::to("units")
                .partition(partition)
                .key(&key)
                .payload("body");
            spate_test_support::send(&producer, record, deadline).unwrap();
        }
    }
    producer.flush(HANG).unwrap();
    cluster.delete_records_below("units", 0, 5);
    cluster.delete_records_below("units", 1, 8);
    let (config, core) = gate_parts(&cluster, "refetch-deleted", SyncClock::system());
    let core = Arc::new(core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1)]);
        for (partition, offsets) in [(0, &[2, 3, 6][..]), (1, &[2, 3][..])] {
            for &offset in offsets {
                let receipt = st.tracker.deliver(&tp(partition), offset).unwrap();
                st.parked.park(tp(partition), offset, receipt, 0);
            }
        }
        st.parked.mark_due(&BTreeSet::from([0]));
    }
    let mut refetch = Refetch::new(&config, Arc::clone(&core))
        .unwrap()
        .with_step(REFETCH_STEP);
    let rendered = spate_test::render_metrics(|| {
        core.attach_metrics(feed_metrics_ctx(false));
        wait_until(HANG, "every parked unit is settled", || {
            if let Some(job) = refetch.next_job() {
                refetch.run_job(job);
            }
            core.lock().parked.is_empty()
        });
    });
    let st = core.lock();
    assert_eq!(
        st.gating
            .iter()
            .map(|g| g.unit.id.as_str())
            .collect::<Vec<_>>(),
        ["u6"]
    );
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(6));
    assert_eq!(st.tracker.commit_point(&tp(1)), Some(4));
    assert_eq!(
        feed_metric(&rendered, "offsets_skipped_total", &[("topic", "units")]),
        Some(4.0)
    );
}
