use super::*;

/// A rebalance error on one consumer while another keeps its lanes
/// opens no assignment deadline, since the source still holds
/// partitions.
#[test]
fn an_error_beside_live_lanes_opens_no_deadline() {
    let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
    push_intent_to(
        &source,
        1,
        Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
    );
    assert!(matches!(
        source.poll_events(Duration::ZERO),
        Ok(SourceEvent::LanesRevoked { .. })
    ));
    assert!(
        source.assignment_wait.is_none(),
        "consumer 0 still holds partition 0"
    );
}

/// Past the deadline the member reports a fatal error, naming the
/// group, the last rebalance event, how long it has held nothing and
/// the last consumer error.
#[test]
fn an_expired_deadline_is_fatal_and_names_the_group() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::from_secs(300);

    let error = assignment_deadline_error(
        &cfg,
        &test_store().brokers,
        Duration::from_secs(301),
        Some("a rebalance error"),
        Some((
            Duration::from_secs(12),
            &SourceError::retryable("consumer poll: SSL"),
        )),
    )
    .expect("the deadline has passed");

    assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
    assert!(
        error.reason().contains("no partition assignment for 301s"),
        "{error}"
    );
    assert!(
        error.reason().contains("after a rebalance error"),
        "names the last rebalance event: {error}"
    );
    assert!(
        error.reason().contains(r#"group "test""#),
        "names the group: {error}"
    );
    assert!(
        error.reason().ends_with("; last consumer error 12s ago"),
        "names the last consumer error's age: {error}"
    );
    assert_eq!(
        std::error::Error::source(&error)
            .and_then(|e| e.downcast_ref::<SourceError>())
            .map(SourceError::reason),
        Some("consumer poll: SSL"),
        "carries the last consumer error"
    );
}

/// A member inside the deadline keeps running, and the deadline
/// itself is exclusive: waiting exactly `assignment_timeout` is
/// still inside it.
#[test]
fn a_member_inside_the_deadline_keeps_running() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::from_secs(300);

    assert!(
        assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            Duration::from_secs(299),
            Some("a revocation"),
            None
        )
        .is_none()
    );
    assert!(
        assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            Duration::from_secs(300),
            Some("a revocation"),
            None
        )
        .is_none(),
        "the deadline is exclusive"
    );
}

/// A zero timeout disables the deadline in either window, however
/// long the member has held nothing.
#[test]
fn a_zero_timeout_disables_the_deadline() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::ZERO;
    cfg.startup_timeout = Duration::ZERO;
    let a_day = Duration::from_secs(86_400);

    assert!(
        assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            a_day,
            Some("a revocation"),
            None
        )
        .is_none()
    );
    assert!(
        assignment_deadline_error(&cfg, &test_store().brokers, a_day, None, None).is_none(),
        "a member still waiting for its first assignment"
    );
}

/// Before the first assignment `startup_timeout` is the deadline,
/// and the much longer `assignment_timeout` does not govern that
/// window. Its error names the topic, the brokers and the last
/// consumer error with its age.
#[test]
fn the_startup_window_has_its_own_deadline_and_message() {
    let mut cfg = test_config();
    cfg.startup_timeout = Duration::from_secs(30);
    cfg.assignment_timeout = Duration::from_secs(300);

    assert!(
        assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            Duration::from_secs(30),
            None,
            None
        )
        .is_none(),
        "the deadline is exclusive"
    );
    let error = assignment_deadline_error(
        &cfg,
        &test_store().brokers,
        Duration::from_secs(31),
        None,
        Some((
            Duration::from_secs(2),
            &SourceError::retryable("consumer poll: SSL"),
        )),
    )
    .expect("the startup deadline has passed");

    assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
    assert!(
        error
            .reason()
            .contains("no partition assignment within 31s"),
        "{error}"
    );
    assert!(
        error.reason().contains(r#"topic "orders""#),
        "names the topic: {error}"
    );
    assert!(
        error.reason().contains(r#"brokers "localhost:9092""#),
        "names the brokers: {error}"
    );
    assert_eq!(
        spate_core::error::chain(&error),
        format!(
            "source error (Fatal): {}; last consumer error 2s ago: source error \
             (Retryable): consumer poll: SSL",
            error.reason().split("; last").next().unwrap()
        ),
        "names the last consumer error: {error}"
    );
}

/// `open` opens the startup window, and a loss before the first
/// assignment leaves it alone: the member is still starting up, so
/// `startup_timeout` keeps governing and the wait keeps running from
/// `open` rather than from the event.
#[test]
fn a_loss_before_the_first_assignment_stays_in_the_startup_window() {
    let mut source = KafkaSource::new(test_config(), test_store()).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");

    let opened_at = source
        .assignment_wait
        .as_ref()
        .expect("open arms the startup wait")
        .since;

    source.note_assignment_loss("a revocation".to_owned());

    let wait = source.assignment_wait.as_ref().expect("still waiting");
    assert!(wait.cause.is_none(), "the startup window still governs");
    assert_eq!(wait.since, opened_at, "the wait still runs from open");
}

/// `poll_events` reports the deadline error ahead of the consumer
/// poll, so the transport errors of brokers it cannot reach do not
/// hide it.
#[test]
fn poll_events_reports_an_expired_deadline() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::from_millis(1);
    let mut source = opened_source_with(cfg, &[]);
    let clock = freeze(&mut source);
    source.note_assignment_loss("a revocation".to_owned());
    clock.advance(Duration::from_millis(2));

    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("no partition assignment for"), "{e}");
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// The WARN lines saying `assignment_timeout` governs a taken join.
fn extensions(lines: &[String]) -> Vec<&String> {
    lines
        .iter()
        .filter(|l| l.contains("the group has taken this source's join"))
        .collect()
}

/// A source of `consumers` waiting on joins the group has taken, under a
/// 30 s `startup_timeout` and a 300 s `assignment_timeout`.
fn joining(consumers: usize) -> (KafkaSource, Arc<TestClock>) {
    let mut cfg = test_config();
    cfg.startup_timeout = Duration::from_secs(30);
    cfg.assignment_timeout = Duration::from_secs(300);
    let (mut source, clock) = opened_unassigned(cfg, consumers);
    for member in &mut source.members {
        member.member_id = Some(true);
    }
    (source, clock)
}

/// Poll once and assert the fatal error of the `startup_timeout` window.
fn assert_startup_error(source: &mut KafkaSource) {
    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(
                e.reason().starts_with("no partition assignment within"),
                "{e}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// A source whose joins the group has taken outlives `startup_timeout`,
/// says so once, and fails at `assignment_timeout` counted from `open`.
/// Regression for #3053.
#[test]
fn a_taken_join_waits_until_assignment_timeout() {
    let (mut source, clock) = joining(2);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        clock.advance(Duration::from_secs(30) + Duration::from_nanos(1));
        poll_quiet(&mut source);
        clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
        poll_quiet(&mut source);
    });
    let extensions = extensions(&lines);
    assert_eq!(extensions.len(), 1, "{lines:?}");
    assert!(extensions[0].contains("test"), "{lines:?}");
    assert!(extensions[0].contains("orders"), "{lines:?}");

    clock.advance(Duration::from_nanos(1));
    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(
                e.reason().starts_with(
                    "no partition assignment for 300.000000001s after joining the group \
                     (group \"test\", topic \"orders\")"
                ),
                "{e}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// The startup window governs a taken join up to and including
/// `startup_timeout`.
#[test]
fn a_taken_join_is_not_extended_before_startup_timeout() {
    let (mut source, clock) = joining(1);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        clock.advance(Duration::from_secs(30));
        poll_quiet(&mut source);
    });
    assert!(extensions(&lines).is_empty(), "{lines:?}");
    let wait = source.assignment_wait.as_ref().expect("still waiting");
    assert_eq!(wait.cause, None);
}

/// An offer that is already queued when `startup_timeout` passes is
/// accepted.
#[test]
fn an_offer_queued_at_startup_timeout_is_accepted() {
    let (mut source, clock) = joining(1);
    push_intent(&source, Intent::Assign(tpl_of(&[0])));
    clock.advance(Duration::from_secs(31));
    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::LanesAssigned(lanes)) => {
            assert_eq!(lanes.len(), 1);
        }
        other => panic!("expected the offer's lane, got {other:?}"),
    }
    assert_eq!(source.committable_partitions(0), [0]);
    assert!(source.assignment_wait.is_none());
}

/// A source with the `group.instance.id` `instance` and no member id,
/// waiting on its join under a 30 s `startup_timeout` and a 300 s
/// `assignment_timeout`. The group coordinator gives `answer`.
fn joining_static(instance: &str, answer: Option<JoinAnswer>) -> (KafkaSource, Arc<TestClock>) {
    let mut cfg = test_config();
    cfg.startup_timeout = Duration::from_secs(30);
    cfg.assignment_timeout = Duration::from_secs(300);
    cfg.rdkafka
        .insert("group.instance.id".to_owned(), instance.to_owned());
    let (mut source, clock) = opened_unassigned(cfg, 1);
    source.members[0].member_id = Some(false);
    source.members[0].join_answer = Some(answer);
    (source, clock)
}

/// How many requests the source sent about its join.
fn queries(source: &KafkaSource) -> usize {
    source.members[0].join_queries.len()
}

/// A static member outlives `startup_timeout` once the group says it
/// holds the join, and then fails at `assignment_timeout`. Regression for
/// #3060.
#[test]
fn a_held_static_join_waits_until_assignment_timeout() {
    let (mut source, clock) = joining_static("a", Some(JoinAnswer::Held));
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        clock.advance(Duration::from_secs(25));
        poll_quiet(&mut source);
        poll_quiet(&mut source);
        clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
        poll_quiet(&mut source);
        clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
        poll_quiet(&mut source);
    });
    assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
    assert_eq!(queries(&source), 1, "nothing is asked after `Held`");

    clock.advance(Duration::from_nanos(1));
    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("after joining the group"), "{e}");
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// A static member fails at `startup_timeout` under any other answer, or
/// none.
#[test]
fn a_static_join_the_group_does_not_hold_fails_at_startup_timeout() {
    for answer in [
        None,
        Some(JoinAnswer::NotHeld),
        Some(JoinAnswer::Failed(RDKafkaErrorCode::OperationTimedOut)),
    ] {
        let (mut source, clock) = joining_static("a", answer);
        clock.advance(Duration::from_secs(25));
        poll_quiet(&mut source);
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 1, "{answer:?}");
        clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
        assert_startup_error(&mut source);
    }
}

/// The source asks again one second after an answer that is not `Held`,
/// and a later `Held` still counts.
#[test]
fn a_static_join_is_asked_about_once_a_second() {
    let (mut source, clock) = joining_static("a", Some(JoinAnswer::NotHeld));
    clock.advance(Duration::from_secs(25));
    poll_quiet(&mut source);
    poll_quiet(&mut source);
    source.members[0].join_answer = Some(Some(JoinAnswer::Held));
    clock.advance(Duration::from_secs(1) - Duration::from_nanos(1));
    poll_quiet(&mut source);
    assert_eq!(queries(&source), 1);
    clock.advance(Duration::from_nanos(1));
    poll_quiet(&mut source);
    assert_eq!(queries(&source), 2);
    poll_quiet(&mut source);
    clock.advance(Duration::from_secs(5));
    poll_quiet(&mut source);
}

/// One request is out at a time.
#[test]
fn a_static_join_waits_for_an_answer_before_it_asks_again() {
    let (mut source, clock) = joining_static("a", None);
    clock.advance(Duration::from_secs(25));
    for _ in 0..4 {
        poll_quiet(&mut source);
        clock.advance(Duration::from_secs(1));
    }
    assert_eq!(queries(&source), 1);
}

/// The source asks from 5 s before `startup_timeout`, and each request
/// fails by then.
#[test]
fn a_static_join_is_asked_about_near_startup_timeout() {
    let (mut source, clock) = joining_static("a", None);
    clock.advance(Duration::from_secs(25) - Duration::from_nanos(1));
    poll_quiet(&mut source);
    assert_eq!(queries(&source), 0);
    clock.advance(Duration::from_nanos(1));
    poll_quiet(&mut source);
    assert_eq!(source.members[0].join_queries, [Duration::from_secs(5)]);
}

/// Under a `startup_timeout` shorter than 10 s the source asks in its last
/// half, and the request's limit is at least 1 ms.
#[test]
fn a_short_startup_timeout_is_asked_about_in_its_last_half() {
    for (timeout, limit) in [
        (Duration::from_secs(4), Duration::from_secs(2)),
        (Duration::from_millis(1), Duration::from_millis(1)),
    ] {
        let (mut source, clock) = joining_static("a", None);
        source.config.startup_timeout = timeout;
        clock.advance(timeout / 2 - Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 0, "{timeout:?}");
        clock.advance(Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(source.members[0].join_queries, [limit], "{timeout:?}");
    }
}

/// Nothing is asked about a join the group is known to have taken, with
/// `startup_timeout` off, or for a member with no instance id.
#[test]
fn only_a_waiting_static_member_is_asked_about() {
    let (mut taken, taken_clock) = joining_static("a", None);
    taken.members[0].member_id = Some(true);
    let (mut off, off_clock) = joining_static("a", None);
    off.config.startup_timeout = Duration::ZERO;
    let (empty, empty_clock) = joining_static("", None);
    let (mut dynamic, dynamic_clock) = joining(1);
    dynamic.members[0].member_id = Some(false);
    for (name, mut source, clock) in [
        ("taken", taken, taken_clock),
        ("off", off, off_clock),
        ("empty", empty, empty_clock),
        ("dynamic", dynamic, dynamic_clock),
    ] {
        clock.advance(Duration::from_secs(30));
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 0, "{name}");
    }
}

/// An accepted assignment drops the request still out, which holds a
/// reference to the consumer.
#[test]
fn an_accepted_assignment_drops_the_request_about_the_join() {
    let (mut source, clock) = joining_static("a", None);
    clock.advance(Duration::from_secs(25));
    poll_quiet(&mut source);
    assert_eq!(Arc::strong_count(&source.members[0].consumer), 2);
    push_intent(&source, Intent::Assign(tpl_of(&[0])));
    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::LanesAssigned(lanes)) => drop(lanes),
        other => panic!("expected the offer's lane, got {other:?}"),
    }
    assert_eq!(Arc::strong_count(&source.members[0].consumer), 1);
}

/// With `assignment_timeout` off, a taken join is waited for without a
/// deadline.
#[test]
fn a_taken_join_has_no_deadline_when_assignment_timeout_is_off() {
    let (mut source, clock) = joining(1);
    source.config.assignment_timeout = Duration::ZERO;
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        clock.advance(Duration::from_hours(24));
        poll_quiet(&mut source);
        poll_quiet(&mut source);
    });
    assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
}

/// With `startup_timeout` off, `assignment_timeout` does not end the
/// wait for a first assignment.
#[test]
fn a_taken_join_has_no_deadline_when_startup_timeout_is_off() {
    let (mut source, clock) = joining(1);
    source.config.startup_timeout = Duration::ZERO;
    clock.advance(Duration::from_hours(24));
    poll_quiet(&mut source);
}

/// One consumer the group has not taken keeps the source under
/// `startup_timeout`.
#[test]
fn a_consumer_without_a_member_id_keeps_the_startup_deadline() {
    let (mut source, clock) = joining(2);
    source.members[1].member_id = Some(false);
    clock.advance(Duration::from_secs(31));
    assert_startup_error(&mut source);
}

/// A coordinator move clears the client's member id until it rejoins. A
/// `startup_timeout` that passes meanwhile does not end the run.
#[test]
fn a_taken_join_is_remembered_when_the_member_id_is_cleared() {
    let (mut source, clock) = joining(2);
    poll_quiet(&mut source);
    source.members[0].member_id = Some(false);
    clock.advance(Duration::from_secs(31));
    poll_quiet(&mut source);
}

/// An offer held for the other consumer's when `startup_timeout` passes
/// is accepted with it.
#[test]
fn an_offer_held_for_a_peer_at_startup_timeout_is_accepted() {
    let (mut source, clock) = joining(2);
    clock.advance(Duration::from_secs(29));
    push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0])));
    poll_quiet(&mut source);
    push_intent_to(&source, 1, Intent::Assign(tpl_of(&[1])));
    clock.advance(Duration::from_secs(2));
    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::LanesAssigned(lanes)) => assert_eq!(lanes.len(), 2),
        other => panic!("expected both lanes, got {other:?}"),
    }
}

/// A start position that keeps failing leaves the source under
/// `startup_timeout`.
#[test]
fn a_failing_start_keeps_the_startup_deadline() {
    let (mut source, clock) = joining(1);
    source.members[0].phase = Phase::Held(tpl_of(&[0]));
    source.start_retry_at = Some(source.clock.now() + START_RETRY_PACE);
    clock.advance(Duration::from_secs(31));
    assert_startup_error(&mut source);
}

/// An `assignment_timeout` that has passed as well extends nothing, so
/// the run ends with the startup error and no line says it waits.
#[test]
fn a_shorter_assignment_timeout_does_not_extend_a_taken_join() {
    let (mut source, clock) = joining(1);
    source.config.assignment_timeout = Duration::from_secs(20);
    clock.advance(Duration::from_secs(31));
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        assert_startup_error(&mut source);
    });
    assert!(extensions(&lines).is_empty(), "{lines:?}");
}

/// A source that names a missing topic never joins, so it fails at
/// `startup_timeout`.
#[test]
fn a_missing_topic_keeps_the_startup_deadline() {
    let cluster = MockKafka::new();
    let mut cfg = test_config();
    cfg.startup_timeout = Duration::from_secs(30);
    let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
    let (mut source, clock) = opened_unassigned_over(cfg, store, 1);
    spate_test::wait_until(HANG, "the missing topic's error", || {
        let _ = source.poll_events(Duration::from_millis(50));
        source.last_consumer_error.is_some()
    });
    clock.advance(Duration::from_secs(31));
    assert_startup_error(&mut source);
}

/// Drive `poll_events` until the consumer has reported a broker
/// transport failure and its latest error is `AllBrokersDown`.
fn poll_until_brokers_down(source: &mut KafkaSource) {
    let (mut transport, mut down) = (false, false);
    spate_test::wait_until(HANG, "a transport failure, then AllBrokersDown", || {
        if let Err(e) = source.poll_events(Duration::from_millis(50)) {
            let e = spate_core::error::chain(&e);
            transport |= e.contains("BrokerTransportFailure");
            down = e.contains("AllBrokersDown");
        }
        transport && down
    });
}

/// The deadline error names the last consumer error with librdkafka's
/// text, and `AllBrokersDown` is never that error.
fn assert_names_the_transport_failure(source: &mut KafkaSource, window: &str) {
    match source.poll_events(Duration::from_millis(50)) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains(window), "{e}");
            assert!(e.reason().contains("last consumer error"), "{e}");
            let shown = spate_core::error::chain(&e);
            assert!(shown.contains("BrokerTransportFailure"), "{shown}");
            assert!(shown.contains("Connection refused"), "{shown}");
            assert!(!shown.contains("AllBrokersDown"), "{shown}");
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// Pins that a consumer error carries the client's error and that
/// neither it nor the lines logged while polling show a configured
/// password.
#[cfg(feature = "tls")]
#[test]
fn a_consumer_error_carries_no_configured_password() {
    let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "spate"),
        ("sasl.password", "hunter2"),
    ] {
        store.rdkafka.insert(key.to_owned(), value.into());
    }
    let mut failed = None;
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
        freeze(&mut source);
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        spate_test::wait_until(HANG, "a consumer error", || {
            failed = source.poll_events(Duration::from_millis(50)).err();
            failed.is_some()
        });
    });
    let failed = failed.expect("set by the wait");
    assert!(
        spate_core::error::find_source::<rdkafka::error::KafkaError>(&failed).is_some(),
        "{failed:?}"
    );
    for shown in [spate_core::error::chain(&failed), format!("{failed:?}")] {
        assert!(!shown.contains("hunter2"), "{shown}");
    }
    assert!(!lines.is_empty());
    for line in &lines {
        assert!(!line.contains("hunter2"), "{line}");
    }
}

/// The deadline error gives the last consumer error's age as time
/// before the error is reported, which holds for an error recorded
/// after the deadline passed.
#[test]
fn an_error_after_the_deadline_is_reported_by_its_age() {
    let (mut source, clock) = opened_unassigned(test_config(), 1);
    clock.advance(Duration::from_secs(10));
    spate_test::wait_until(HANG, "a consumer error", || {
        let _ = source.poll_events(Duration::from_millis(50));
        source.last_consumer_error.is_some()
    });

    // The deadline passed 1ns after `open`, before the error arrived.
    source.config.startup_timeout = Duration::from_nanos(1);
    clock.advance(Duration::from_secs(2));
    match source.poll_events(Duration::from_millis(50)) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(!e.reason().contains("before the deadline"), "{e}");
            let shown = spate_core::error::chain(&e);
            assert!(
                shown.contains("; last consumer error 2s ago: ")
                    && shown.contains("consumer poll: "),
                "{shown}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// A member that never joins because its brokers refuse the
/// connection fails at `startup_timeout` with the refusal in the
/// error. Regression for #711.
#[test]
fn the_startup_deadline_names_the_last_consumer_error() {
    let (mut source, clock) = opened_unassigned(test_config(), 1);

    poll_until_brokers_down(&mut source);
    source.config.startup_timeout = Duration::from_nanos(1);
    clock.advance(Duration::from_secs(1));
    assert_names_the_transport_failure(&mut source, "no partition assignment within");
}

/// A member that lost its partitions and cannot reach a broker fails
/// at `assignment_timeout` with the refusal in the error.
/// Regression for #711.
#[test]
fn the_assignment_deadline_names_the_last_consumer_error() {
    let mut source = opened_source(&[]);
    let clock = freeze(&mut source);
    source.note_assignment_loss("a revocation".to_owned());

    poll_until_brokers_down(&mut source);
    source.config.assignment_timeout = Duration::from_nanos(1);
    clock.advance(Duration::from_secs(1));
    assert_names_the_transport_failure(&mut source, "no partition assignment for");
}

/// Whether `outcome` is the assignment deadline's error.
fn is_deadline_error(outcome: &Result<SourceEvent<KafkaLane>, SourceError>) -> bool {
    matches!(outcome, Err(e) if e.reason().starts_with("no partition assignment"))
}

/// The startup window runs on the source's clock from `open` and
/// ends once that clock is past `startup_timeout`.
#[test]
fn the_startup_window_ends_at_startup_timeout() {
    let mut cfg = test_config();
    cfg.startup_timeout = Duration::from_secs(30);
    let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let clock = freeze(&mut source);
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");

    clock.advance(Duration::from_secs(30));
    let outcome = source.poll_events(Duration::from_millis(50));
    assert!(!is_deadline_error(&outcome), "{outcome:?}");
    clock.advance(Duration::from_nanos(1));
    match source.poll_events(Duration::from_millis(50)) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(
                e.reason()
                    .starts_with("no partition assignment within 30.000000001s"),
                "{e}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// The assignment window runs on the source's clock from the loss of
/// the last partition and ends once that clock is past
/// `assignment_timeout`.
#[test]
fn the_assignment_window_runs_from_the_loss() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::from_secs(300);
    let mut source = opened_source_with(cfg, &[]);
    let clock = freeze(&mut source);
    clock.advance(Duration::from_secs(3600));
    source.note_assignment_loss("a revocation".to_owned());

    clock.advance(Duration::from_secs(300));
    let outcome = source.poll_events(Duration::from_millis(50));
    assert!(!is_deadline_error(&outcome), "{outcome:?}");
    clock.advance(Duration::from_nanos(1));
    match source.poll_events(Duration::from_millis(50)) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(
                e.reason()
                    .starts_with("no partition assignment for 300.000000001s after a revocation"),
                "{e}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// The deadline error gives the last consumer error's age on the
/// source's clock.
#[test]
fn the_deadline_error_gives_the_last_errors_age() {
    let (mut source, clock) = opened_unassigned(test_config(), 1);
    spate_test::wait_until(HANG, "a consumer error", || {
        let _ = source.poll_events(Duration::from_millis(50));
        source.last_consumer_error.is_some()
    });

    source.config.startup_timeout = Duration::from_secs(10);
    clock.advance(Duration::from_secs(12));
    match source.poll_events(Duration::from_millis(50)) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            let shown = spate_core::error::chain(&e);
            assert!(
                shown.contains("; last consumer error 12s ago: ")
                    && shown.contains("consumer poll: "),
                "{shown}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// The revocation that releases a member's last partitions arms the
/// deadline, once `unassign` completes it on the following call.
/// This is the path every eager rebalance takes.
#[test]
fn a_revocation_arms_the_deadline() {
    let mut source = opened_source(&[(0, 0)]);
    push_intent(&source, Intent::Revoke(source.tpl_for([0])));

    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::LanesRevoked { lanes, barrier }) => {
            assert_eq!(lanes, vec![LaneId(0)]);
            barrier.arrive(); // the driver drained
        }
        other => panic!("expected LanesRevoked, got {other:?}"),
    }

    poll_quiet(&mut source);
    let wait = source
        .assignment_wait
        .as_ref()
        .expect("the release arms it");
    assert_eq!(wait.cause.as_deref(), Some("a revocation"));
}

/// A rebalance error that gives up every partition is the last
/// consumer error, so the deadline error carries its code as the
/// source.
#[test]
fn a_rebalance_error_is_the_deadline_errors_source() {
    let mut cfg = test_config();
    cfg.assignment_timeout = Duration::from_secs(300);
    let mut source = opened_source_with(cfg, &[]);
    let clock = freeze(&mut source);
    push_error(&source, RDKafkaErrorCode::RebalanceInProgress);
    let first = source.poll_events(Duration::ZERO);
    assert!(first.is_err(), "{first:?}");
    clock.advance(Duration::from_secs(301));
    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            let shown = spate_core::error::chain(&e);
            assert_eq!(e.class(), ErrorClass::Fatal, "{shown}");
            assert!(
                shown.contains("; last consumer error 301s ago: "),
                "{shown}"
            );
            assert_eq!(
                spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                Some(&RDKafkaErrorCode::RebalanceInProgress),
                "{shown}"
            );
        }
        other => panic!("expected the deadline error, got {other:?}"),
    }
}

/// An assignment clears the deadline and the recorded consumer error
/// even when it is empty. A group with more members than partitions
/// hands some member nothing, and that member keeps running: it is in
/// the group, and the next rebalance can give it partitions.
#[test]
fn an_accepted_empty_assignment_clears_the_deadline() {
    let mut source = opened_source(&[]);
    push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert!(e.reason().contains("rebalance error"), "{e}");
            assert_eq!(
                spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                Some(&RDKafkaErrorCode::RebalanceInProgress)
            );
        }
        other => panic!("expected the classified error, got {other:?}"),
    }
    let cause = source
        .assignment_wait
        .as_ref()
        .and_then(|wait| wait.cause.clone())
        .expect("the error arms the deadline");
    assert!(
        cause == "a rebalance error",
        "the error arms the deadline and names itself: {cause}"
    );

    source.last_consumer_error = Some((
        Stopwatch::start(&*source.clock),
        SourceError::retryable("consumer poll: SSL"),
    ));
    push_intent(&source, Intent::Assign(TopicPartitionList::new()));
    poll_quiet(&mut source);
    assert!(source.assignment_wait.is_none());
    assert!(source.last_consumer_error.is_none());
}
