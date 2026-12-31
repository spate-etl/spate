use super::*;

/// Answer every request after 4 s, past `socket.timeout.ms`, so a commit
/// is never answered.
fn slow(cluster: &MockKafka) {
    cluster
        .broker_round_trip_time(-1, Duration::from_secs(4))
        .unwrap();
}

/// Pins that a commit the group does not answer returns, counts as failed,
/// and is held. Regression for #1772.
#[test]
fn an_unanswered_commit_returns_and_is_held() {
    let (cluster, _, _, _, d) = past_a_marker("unanswered", SyncClock::system());
    slow(&cluster);
    let (cluster, d, committed) = on_driver(cluster, d, "a commit to a slow coordinator", |d| {
        d.commit_finished("periodic")
    });
    assert!(!committed, "an unanswered commit counted as made");
    assert!(
        d.consumer.held.is_some(),
        "the unanswered commit was let go"
    );
    drop((d, cluster));
}

/// Pins that a held commit holds back the next: a periodic commit checks it
/// without waiting and sends nothing while it is unanswered.
#[test]
fn a_held_commit_holds_back_the_next() {
    let (cluster, _, _, _, d) = past_a_marker("held-holds", SyncClock::system());
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    let (cluster, d, committed) = on_driver(cluster, d, "the second commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(!committed);
    let waits = waits(&d);
    assert!(
        matches!(waits[..], [Wait::Sent(_), Wait::Held(Duration::ZERO)]),
        "{waits:?}"
    );
    drop((d, cluster));
}

/// Pins that a held commit answered once the coordinator recovers lets the
/// next commit through, so holding never stops commits for good.
#[test]
fn a_held_commit_answered_lets_the_next_through() {
    let (cluster, group, _, _, d) = past_a_marker("held-answered", SyncClock::system());
    let brokers = cluster.bootstrap_servers();
    slow(&cluster);
    let (cluster, mut d, _) = on_driver(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    cluster.broker_round_trip_time(-1, Duration::ZERO).unwrap();
    wait_until(HANG, "a commit after the held one", || {
        d.commit_finished("periodic");
        d.consumer.held.is_none()
            && waits(&d)
                .iter()
                .filter(|w| matches!(w, Wait::Sent(_)))
                .count()
                >= 2
    });
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster));
}

/// Pins that a close whose last commit the group does not answer settles as
/// retryable, and that the consumer thread and the feed's drop return.
/// Regression for #1772.
#[test]
fn a_close_with_an_unanswered_commit_settles_and_drops() {
    let (cluster, _, core, producer, d) = past_a_marker("close-unanswered", SyncClock::system());
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    slow(&cluster);
    let warned = ends(&cluster, d);
    assert!(
        warned
            .iter()
            .any(|l| l.contains("its consumer leaves the group in the background")),
        "{warned:#?}"
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("an unanswered commit is a failed one");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    assert!(
        returns_within(HANG, move || drop(feed)),
        "the feed's drop did not return"
    );
}

/// Pins that the last commit waits only for what is left of the close: with
/// the close's time spent before the commit, the commit gets no wait.
#[test]
fn the_last_commit_waits_only_for_what_is_left_of_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("close-budget", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(11));
    slow(&cluster);
    ends(&cluster, d);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Flush(Duration::ZERO),
            Wait::Sent(Duration::ZERO),
            Wait::Leave(Duration::ZERO)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that the last commit, and the drop's wait for a consumer close
/// held by it, each take at most one group-call bound, 2 s here, however
/// long the close is given.
#[test]
fn the_last_commit_waits_at_most_the_bound() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) = past_a_marker("close-cap", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    slow(&cluster);
    ends(&cluster, d);
    let bound = Duration::from_secs(2);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Flush(Duration::from_secs(5)),
            Wait::Sent(bound),
            Wait::Leave(bound)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that a close behind a held commit waits for it until the close's
/// deadline, where a periodic commit only checks it.
#[test]
fn a_close_waits_for_the_held_commit() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("close-held", SyncClock::new(clock.clone()));
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    ends(&cluster, d);
    let bound = Duration::from_secs(2);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Sent(bound),
            Wait::Flush(Duration::from_secs(5)),
            Wait::Held(bound),
            Wait::Leave(bound)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that a revocation returns while a commit is held, and sends no
/// commit of its own behind it. Regression for #1772.
#[test]
fn a_revocation_behind_a_held_commit_returns_and_sends_nothing() {
    let (cluster, _, _, _, d) = past_a_marker("revoke-held", SyncClock::system());
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    revoke_work(&d);
    let (cluster, d, ()) = on_driver(cluster, d, "the revocation", Driver::serve_intents);
    assert!(
        !d.core.lock().tracker.owned().any(|tp| *tp == work()),
        "the revocation did not give the partition up"
    );
    let waits = waits(&d);
    assert!(
        matches!(waits[..], [Wait::Sent(_), Wait::Held(b)] if b > Duration::ZERO),
        "{waits:?}"
    );
    drop((d, cluster));
}

/// Answer every request after 300 ms, past the first slice of a commit's
/// wait.
fn answering_late(cluster: &MockKafka) {
    cluster
        .broker_round_trip_time(-1, Duration::from_millis(300))
        .unwrap();
}

/// Queue a revocation of the work topic's partition for `d` to serve.
fn revoke_work(d: &Driver) {
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(tpl_of(&[work()])));
}

/// Raise the work topic's partition to the consumer's position, as a
/// periodic commit does, so a revocation has a point to commit.
fn retire(d: &Driver) {
    consumer::retire_offsets(&d.core, |_| (position(d), -1));
}

/// Run `f` on `d` on a thread of its own. [`finish`] takes `d` back with
/// what `f` returned.
fn start<T: Send + 'static>(
    d: Driver,
    f: impl FnOnce(&mut Driver) -> T + Send + 'static,
) -> mpsc::Receiver<(Driver, T)> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut d = d;
        let out = f(&mut d);
        let _ = tx.send((d, out));
    });
    rx
}

/// Take back what [`start`] ran, failing naming `what` when it has not
/// returned.
fn finish<T>(
    cluster: &MockKafka,
    started: &mpsc::Receiver<(Driver, T)>,
    what: &str,
) -> (Driver, T) {
    if let Ok(back) = started.recv_timeout(HANG) {
        return back;
    }
    // Its clients are still connected, and dropping them would wait on them.
    std::mem::forget(cluster.clone());
    panic!("{what} did not return");
}

/// Wait until `waits` holds `wait`.
fn recorded(waits: &std::sync::Mutex<Vec<Wait>>, wait: Wait) {
    wait_until(HANG, &format!("{wait:?} is recorded"), || {
        waits.lock().unwrap().contains(&wait)
    });
}

/// Pins that a periodic commit's wait under way ends when the feed closes:
/// the commit counts as failed and is held for the last commit, with no
/// warning. Regression for #2042.
#[test]
fn a_periodic_commit_wait_ends_when_the_feed_closes() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("periodic-close", SyncClock::new(clock));
    d.call_bound = HOUR;
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    slow(&cluster);
    let started = start(d, |d| {
        let mut committed = None;
        let warned = spate_test::capture_logs(tracing::Level::WARN, || {
            committed = Some(d.commit_finished("periodic"));
        });
        (committed.expect("the commit ran"), warned)
    });
    recorded(&waits, Wait::Sent(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    let (d, (committed, warned)) = finish(&cluster, &started, "the periodic commit");
    assert!(!committed, "a commit the close cut short counted as made");
    assert!(d.consumer.held.is_some(), "the cut commit was let go");
    assert_eq!(*waits.lock().unwrap(), [Wait::Sent(HOUR), Wait::Stopped]);
    let unanswered: Vec<&String> = warned
        .iter()
        .filter(|l| l.contains("has not answered"))
        .collect();
    assert!(unanswered.is_empty(), "{unanswered:#?}");
    drop((d, cluster, feed));
}

/// Pins that a revocation's commit wait under way ends at the close's
/// deadline, here before its own bound. Regression for #2042.
#[test]
fn a_revocation_commit_waits_no_later_than_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("revoke-close", SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    slow(&cluster);
    let started = start(d, Driver::serve_intents);
    recorded(&waits, Wait::Sent(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(10));
    let (d, ()) = finish(&cluster, &started, "the revocation");
    let waits = waits.lock().unwrap().clone();
    assert!(
        matches!(waits[..], [Wait::Sent(HOUR), Wait::Capped(_)]),
        "{waits:?}"
    );
    assert!(
        d.consumer.held.is_some(),
        "the unanswered commit was let go"
    );
    drop((d, cluster, feed));
}

/// Pins that a revocation's wait for a held commit ends at the close's
/// deadline, here before its own bound. Regression for #2042.
#[test]
fn a_revocation_held_wait_waits_no_later_than_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("revoke-held-close", SyncClock::new(clock.clone()));
    slow(&cluster);
    let (cluster, mut d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    d.call_bound = HOUR;
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let started = start(d, Driver::serve_intents);
    recorded(&waits, Wait::Held(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(10));
    let (d, ()) = finish(&cluster, &started, "the revocation");
    let waits = waits.lock().unwrap().clone();
    assert!(
        matches!(
            waits[..],
            [Wait::Sent(_), Wait::Held(HOUR), Wait::Capped(_)]
        ),
        "{waits:?}"
    );
    drop((d, cluster, feed));
}

/// Pins that a revocation during a close still commits when the group
/// answers before the close's deadline, past the wait's first slice.
#[test]
fn a_revocation_during_a_close_commits_when_answered_in_time() {
    let clock = TestClock::frozen();
    let (cluster, group, core, producer, mut d) =
        past_a_marker("revoke-close-answered", SyncClock::new(clock));
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(HOUR).expect("a close");
    answering_late(&cluster);
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster, feed));
}

/// Pins that a close ending no earlier than a revocation's own bound leaves
/// the revocation's wait alone.
#[test]
fn a_close_no_earlier_than_the_revocation_bound_leaves_its_wait_alone() {
    let clock = TestClock::frozen();
    let (cluster, group, core, producer, mut d) =
        past_a_marker("revoke-close-tie", SyncClock::new(clock));
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(HOUR).expect("a close");
    answering_late(&cluster);
    let (cluster, d, ()) = on_driver(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(*waits.lock().unwrap(), [Wait::Sent(HOUR)]);
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster, feed));
}

/// Pins that a commit's wait goes on past its first slice: an answer that
/// comes after it counts.
#[test]
fn a_commit_answered_after_the_first_slice_is_made() {
    let clock = TestClock::frozen();
    // The default `socket.timeout.ms`, and a session that outlasts the
    // wait, so that only the group's answer ends it.
    let (cluster, group, _, _, mut d) =
        served_a_marker("answered-late", SyncClock::new(clock), |group| {
            section_in(LONG_SESSION, group, "")
        });
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    answering_late(&cluster);
    let (cluster, d, committed_now) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(committed_now, "an answered commit counted as failed");
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster));
}

/// Pins that a feed that latches during its close hands its consumer's
/// close off with no more than what is left of the close.
#[test]
fn a_latched_close_hands_off_within_what_is_left() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("latch-handoff", SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(HOUR).expect("a close");
    slow(&cluster);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        consumer::run(d);
        let _ = tx.send(());
    });
    recorded(&waits, Wait::Sent(HOUR));
    core.latch("a test latch");
    clock.advance(HOUR);
    if rx.recv_timeout(HANG).is_err() {
        std::mem::forget(cluster.clone());
        panic!("the consumer thread did not end");
    }
    let waits = waits.lock().unwrap().clone();
    assert!(waits.contains(&Wait::Handoff(Duration::ZERO)), "{waits:?}");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    drop((feed, cluster));
}
