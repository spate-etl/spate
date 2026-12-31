use super::*;
use crate::feed::gate::Gate;

/// Pins the gate's two answers: a unit recorded below the cap is admitted
/// with an attempt write of the recorded count plus one, to its attempt
/// partition, its receipt still held; a unit recorded at the cap moves to
/// the dead-letter topic, unread, with the recorded count in its
/// `spate.deliveries` header, its receipt released, and its offset
/// finishes on a tombstone. Both offsets stay unfinished.
#[test]
fn a_unit_is_admitted_below_the_cap_and_dead_lettered_at_it() {
    let core = core(3);
    core.lock().tracker.assign([tp(0)]);
    let below = gated(&core, 0);
    let at = gated(&core, 1);
    recorded(&core, &below.identity, 2);
    recorded(&core, &at.identity, 3);
    let (below_receipt, at_receipt) = (below.receipt, at.receipt);
    let (below_id, at_id) = (below.identity.clone(), at.identity.clone());

    match admission(&core, below) {
        Some(Write::Attempt(attempt)) => {
            assert_eq!(attempt.attempts, 3);
            assert_eq!(&*attempt.message.topic, "units-attempts");
            assert_eq!(
                attempt.message.partition,
                Some(attempt_partition(&core, &below_id))
            );
            assert_eq!(attempt.message.key.as_deref(), Some(below_id.as_bytes()));
            assert_eq!(
                decode("units-attempts", 0, 0, attempt.message.payload.as_deref()),
                Ok(Entry::Count(3))
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(core.lock().tracker.held(below_receipt).is_some());
    assert_eq!(core.lock().admitting, 2, "the attempt write is in flight");

    match admission(&core, at) {
        Some(Write::Move(moving)) => {
            assert_eq!(moving.to, Destination::DeadLetter(Cause::AttemptCap));
            assert_eq!(moving.finish, Finish::Tombstone(at_id.clone()));
            assert_eq!(&*moving.message.topic, "units-dead");
            assert!(
                built(&moving.message)
                    .contains(&("spate.origin".to_owned(), Some(at_id.as_bytes().to_vec())))
            );
            assert!(
                built(&moving.message)
                    .contains(&(DELIVERIES_HEADER.to_owned(), Some(b"3".to_vec()))),
                "the copy carries the recorded count"
            );
        }
        other => panic!("{other:?}"),
    }
    let mut st = core.lock();
    assert!(st.tracker.held(at_receipt).is_none());
    assert_eq!(st.admitting, 1);
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(0));
}

/// Pins that a delivery whose partition is given up while the gate holds
/// it is skipped, below the cap and at it, and gives back its share of
/// `admitting`.
#[test]
fn a_receipt_released_during_a_gate_pass_is_skipped() {
    let core = core(3);
    core.lock().tracker.assign([tp(0)]);
    let below = gated(&core, 0);
    let at = gated(&core, 1);
    recorded(&core, &at.identity, 3);
    core.lock().tracker.revoke(&[tp(0)]);
    assert!(admission(&core, below).is_none());
    assert!(admission(&core, at).is_none());
    assert_eq!(core.lock().admitting, 0);
}

/// Pins that a parked unit whose offset the group member delivers again is
/// no longer parked: the redelivery replaces its copy, and `forget` drops
/// the parked entry with the copy's receipt, as `on_message` calls them.
#[test]
fn a_parked_unit_delivered_again_is_no_longer_parked() {
    let core = core(10);
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 5).unwrap();
    st.parked.park(tp(0), 5, receipt, 1);
    let kept = st.tracker.deliver(&tp(0), 6).unwrap();
    st.parked.park(tp(0), 6, kept, 1);
    let replaced = st.tracker.replace_copies(&tp(0), 5);
    assert_eq!(replaced, vec![receipt]);
    st.forget(&replaced);
    assert_eq!(st.parked.len(), 1);
    st.parked.mark_due(&std::collections::BTreeSet::from([1]));
    assert!(!st.parked.take(&tp(0), 5, receipt));
    assert!(st.parked.take(&tp(0), 6, kept));
}

/// Pins that a copy at the gate replaced by a redelivery leaves the buffer
/// count, which decides when the partitions pause.
#[test]
fn a_replaced_copy_at_the_gate_leaves_the_buffer_count() {
    let core = core(10);
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let first = st.tracker.deliver(&tp(0), 3).unwrap();
    st.gating.push_back(Gating {
        receipt: first,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 3),
    });
    let replaced = st.tracker.replace_copies(&tp(0), 3);
    st.forget(&replaced);
    let second = st.tracker.deliver(&tp(0), 3).unwrap();
    st.gating.push_back(Gating {
        receipt: second,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 3),
    });
    assert_eq!(st.held_for_reader(), 1);
}

/// Pins that a gate pass whose every watermark read fails puts back each
/// delivery in its order, with `admitting` lowered and the feed still
/// running: a pass over four attempt partitions on an unreachable broker
/// admits nothing and returns.
#[test]
fn a_gate_pass_puts_back_the_deliveries_of_each_failed_watermark_read() {
    const STEP: Duration = Duration::from_millis(100);
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = Arc::new(Core::new(
        &config,
        NonZeroU32::new(4).unwrap(),
        SyncClock::system(),
    ));
    let producer = feed_producer(&config, &core);
    let mut seen = std::collections::BTreeSet::new();
    let mut offsets = Vec::new();
    for offset in 0.. {
        let id = identity(&core, offset);
        if seen.insert(attempt_partition(&core, &id)) {
            offsets.push(offset);
        }
        if seen.len() == 4 {
            break;
        }
    }
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        for &offset in &offsets {
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new("u", Vec::new()),
                identity: identity(&core, offset),
            });
        }
    }
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(STEP)
        .with_request_bound(STEP),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "the pass did not return"
    );
    let st = core.lock();
    assert!(
        st.signal.latched().is_none(),
        "a timed-out read stopped the feed"
    );
    let back: Vec<String> = st.gating.iter().map(|g| g.identity.to_string()).collect();
    let expected: Vec<String> = offsets
        .iter()
        .map(|&o| identity(&core, o).to_string())
        .collect();
    assert_eq!(back, expected);
    assert_eq!(st.admitting, 0);
}

/// Pins that a feed whose gate waits on a watermark read of an unreachable
/// attempt partition drops within a few steps, each read bounded by the
/// gate's step, and that the drop returns once the gate thread has ended.
#[test]
fn a_gate_waiting_on_an_unreachable_attempt_partition_lets_the_feed_drop() {
    let mut feed = idle_feed();
    let gate = Gate::new(
        Arc::clone(&feed.core),
        feed.producer.clone(),
        attempt::test_lister(&unreachable_config("")),
        Duration::from_secs(3600),
    );
    feed.gate = Some(gate.spawn().unwrap());
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&feed.core, 0),
        });
        feed.core.gate_wake.notify_all();
    }
    let core = Arc::clone(&feed.core);
    spate_test::wait_until(HANG, "the gate takes the unit", || {
        core.lock().admitting == 1
    });
    assert!(
        returns_within(HANG, move || drop(feed)),
        "dropping the feed did not return"
    );
    assert_eq!(
        Arc::strong_count(&core),
        1,
        "the gate thread outlived the drop"
    );
}

/// A core over `config` with one unit at the gate, from work partition 0.
fn one_unit_at_the_gate(config: &Trusted) -> Arc<Core> {
    let core = Arc::new(Core::new(config, TWO, SyncClock::system()));
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
    st.gating.push_back(Gating {
        receipt,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 0),
    });
    drop(st);
    core
}

/// Pins that a pass whose watermark read fails does not put back a
/// delivery whose partition was revoked while the pass ran.
#[test]
fn a_delivery_revoked_during_a_pass_is_not_put_back() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let producer = feed_producer(&config, &core);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(1))
        .with_request_bound(Duration::from_secs(1)),
    );
    let pass = gate.start_pass();
    spate_test::wait_until(HANG, "the pass takes the delivery", || {
        core.lock().admitting == 1
    });
    commit_revoked(&core, &[tp(0)], |_| {});
    assert!(
        core.lock().gating.is_empty(),
        "the revocation left the queue"
    );
    pass.join("the pass returns");
    let st = core.lock();
    assert!(
        st.gating.is_empty(),
        "a delivery revoked during the pass went back to the gate: {} entries, held_for_reader {}",
        st.gating.len(),
        st.held_for_reader()
    );
}

/// Pins that dropping a test's handle on a gate pass leaves the pass
/// running: on an unreachable broker a watermark read waits out its bound,
/// an hour in a test gate, and the drop returns while the pass is in it.
#[test]
fn a_pass_in_a_read_is_left_running_when_its_handle_drops() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            feed_producer(&config, &core),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_millis(10)),
    );
    let pass = gate.start_pass();
    spate_test::wait_until(HANG, "the pass begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) >= 1
    });
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass returned from its read"
    );
    assert!(
        returns_within(HANG, move || drop(pass)),
        "dropping the handle joined the pass"
    );
}

/// Pins that an admission dropped while a panic unwinds leaves its threads
/// running: its gate waits out an hour-long watermark read on an
/// unreachable broker, and the unwind returns while the gate is in it.
#[test]
fn an_admission_unwound_past_leaves_a_gate_in_a_read_running() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let admission = cluster::admission(
        &config,
        &core,
        &feed_producer(&config, &core),
        Duration::from_millis(10),
    );
    core.gate_wake.notify_all();
    spate_test::wait_until(HANG, "the gate begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) >= 1
    });
    let unwound = returns_within(HANG, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _admission = admission;
            panic!("a failed wait");
        }));
    });
    assert!(unwound, "the unwind joined the gate thread");
}

/// Pins that a latched feed's gate thread ends without waiting for a stop.
#[test]
fn a_latched_feed_ends_its_gate_thread() {
    let config = unreachable_config("");
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    let handle = Gate::new(
        Arc::clone(&core),
        producer,
        attempt::test_lister(&config),
        config.delivery_timeout,
    )
    .with_step(Duration::from_millis(10))
    .spawn()
    .unwrap();
    core.latch("probe");
    let ended = returns_within(HANG, move || handle.join().unwrap());
    crate::feed::stop(&core);
    assert!(ended, "the gate thread did not end");
}

/// Pins that a feed that stops or latches while a pass reads its
/// watermarks ends the pass before its next read: over four attempt
/// partitions on an unreachable broker, the pass begins the one read it
/// was in when the feed ended, and no other.
#[test]
fn a_feed_that_ends_during_a_pass_ends_it_before_the_next_read() {
    // The stop or latch has to land while the first read waits out its
    // step, so the step is long against the 5 ms poll.
    const STEP: Duration = Duration::from_secs(2);
    let config = unreachable_config("  delivery_timeout: 1h\n");
    for how in ["stopped", "latched"] {
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(4).unwrap(),
            SyncClock::system(),
        ));
        let producer = feed_producer(&config, &core);
        let mut seen = std::collections::BTreeSet::new();
        let mut offsets = Vec::new();
        for offset in 0.. {
            if seen.insert(attempt_partition(&core, &identity(&core, offset))) {
                offsets.push(offset);
            }
            if seen.len() == 4 {
                break;
            }
        }
        {
            let mut st = core.lock();
            st.tracker.assign([tp(0)]);
            for &offset in &offsets {
                let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u", Vec::new()),
                    identity: identity(&core, offset),
                });
            }
        }
        let gate = Arc::new(
            Gate::new(
                Arc::clone(&core),
                producer,
                attempt::test_lister(&config),
                config.delivery_timeout,
            )
            .with_step(STEP)
            .with_request_bound(STEP),
        );
        let pass = gate.start_pass();
        spate_test::wait_until(HANG, "the pass begins a read", || {
            core.gate_reads.load(Ordering::SeqCst) >= 1
        });
        if how == "stopped" {
            crate::feed::stop(&core);
        } else {
            drop(core.latch("probe"));
        }
        assert!(
            pass.returned_within(HANG),
            "the pass of a {how} feed did not return"
        );
        assert_eq!(
            core.gate_reads.load(Ordering::SeqCst),
            1,
            "the pass of a {how} feed began a read after the feed ended"
        );
    }
}

/// Pins that a gate pass with nothing it may take waits a step before it
/// returns, so the gate thread does not spin: on an idle feed, and on a
/// stopping feed with a delivery at the gate. The pass begins a step wait
/// and returns only once the feed stops.
#[test]
fn a_gate_pass_with_nothing_to_take_waits_a_step() {
    for stopping in [false, true] {
        let feed = idle_feed();
        if stopping {
            {
                let mut st = feed.core.lock();
                st.tracker.assign([tp(0)]);
                let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u0", b"body".to_vec()),
                    identity: identity(&feed.core, 0),
                });
            }
            feed.stop_receiving();
        }
        let gate = Arc::new(
            Gate::new(
                Arc::clone(&feed.core),
                feed.producer.clone(),
                attempt::test_lister(&unreachable_config("")),
                Duration::from_secs(3600),
            )
            .with_step(Duration::from_secs(3600)),
        );
        let pass = gate.start_pass();
        let mut returned = false;
        spate_test::wait_until(HANG, "the pass begins a step wait or returns", || {
            returned = pass.returned_within(Duration::ZERO);
            returned || feed.core.lock().step_waits >= 1
        });
        assert!(
            !returned,
            "a pass with nothing to take returned at once (stopping: {stopping})"
        );
        crate::feed::stop(&feed.core);
        assert!(
            pass.returned_within(HANG),
            "the stop did not end the wait (stopping: {stopping})"
        );
    }
}
