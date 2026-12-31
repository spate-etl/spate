use super::*;

/// Where the runtime's pause of `partition` on consumer 0 stands.
fn client_pause(source: &KafkaSource, partition: i32) -> Option<EnginePause> {
    source.members[0].engine_paused.get(&partition).copied()
}

/// A second pause of a lane keeps the instant its first set, and the
/// pause reaches the client once that instant comes.
#[test]
fn a_repeated_pause_keeps_its_first_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause of a lane whose pause has reached the client leaves it there,
/// so the next resume reaches the client too.
#[test]
fn a_pause_after_one_that_landed_stays_landed() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause lands on the first poll after it falls due, however late that
/// poll comes.
#[test]
fn a_pause_lands_on_a_poll_after_its_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT * 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause that lands leaves one due later waiting for its own instant.
#[test]
fn a_landing_leaves_a_later_pause_due() {
    let mut source = opened_source(&[(0, 0), (1, 1)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.pause(&[LaneId(1)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Due { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
}

/// After a landing, the earliest of the pauses still due decides the
/// next pass, so each lands at its own instant.
#[test]
fn the_earliest_remaining_pause_decides_the_next_landing() {
    let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(1)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(2)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
}

/// The log line for a landing names partitions up to the cap, and the
/// pause still lands on every one.
#[test]
fn a_landing_logs_partitions_up_to_the_cap() {
    let lanes: Vec<(u32, i32)> = (0..65).zip(0..65).collect();
    let ids: Vec<LaneId> = lanes.iter().map(|&(lane, _)| LaneId(lane)).collect();
    let mut source = opened_source(&lanes);
    let clock = freeze(&mut source);
    source.pause(&ids).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || poll_quiet(&mut source));
    let landed: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("paused partitions at the client"))
        .collect();
    assert_eq!(landed.len(), 1, "{lines:#?}");
    assert!(landed[0].contains("partitions=0, 1, "), "{}", landed[0]);
    assert!(landed[0].contains(", 63 and 1 more"), "{}", landed[0]);
    for (_, partition) in lanes {
        assert_eq!(
            client_pause(&source, partition),
            Some(EnginePause::Landed),
            "partition {partition}"
        );
    }
}

/// A pause for a partition the consumer no longer holds is dropped when
/// it falls due.
#[test]
fn a_landing_drops_a_pause_for_a_partition_no_longer_held() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    source.members[0].assignment.clear();
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    assert!(source.members[0].engine_paused.is_empty());
}

/// The runtime's resume ends a pause whether or not it reached the
/// client, and nothing lands afterwards. A pause that had not landed is
/// kept as lifted.
#[test]
fn resume_ends_a_pause_whether_or_not_it_landed() {
    let mut source = opened_source(&[(0, 0), (1, 1)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    source.pause(&[LaneId(1)]).expect("pause");
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Due { .. })
    ));
    source.resume(&[LaneId(0), LaneId(1)]).expect("resume");
    assert_eq!(client_pause(&source, 0), None);
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Lifted { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), None);
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Lifted { .. })
    ));
}

/// A pause after one the runtime lifted, with no poll of the partition
/// between them, keeps the first pause's instant.
#[test]
fn a_pause_with_no_poll_since_the_last_keeps_its_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    // Polled before the first pause, and not between the two.
    let shared = Arc::new(Shared::new(None, -1));
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.members[0].watermarks.insert(0, shared);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A poll the pipeline thread makes after it resumes, before the source
/// hears of the resume, starts the wait again: the poll count is taken
/// when the pause begins.
#[test]
fn a_poll_before_the_source_hears_of_the_resume_starts_the_wait_again() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    // The pipeline thread resumes on its own and polls the lane, then
    // pauses again before the controller's next pass.
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.resume(&[LaneId(0)]).expect("resume");
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert!(matches!(
        client_pause(&source, 0),
        Some(EnginePause::Due { .. })
    ));
}

/// A pause that takes back an instant already past lands on the next
/// poll, even after a poll that found nothing due.
#[test]
fn a_reclaimed_instant_lands_on_the_next_poll() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
    poll_quiet(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// After a poll restarts the wait, a later pause with no poll since keeps
/// the restarted instant.
#[test]
fn a_restarted_wait_is_kept_across_a_later_unpolled_pause() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    source.resume(&[LaneId(0)]).expect("resume");
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A poll of the partition between two pauses starts the wait again.
#[test]
fn a_poll_between_pauses_starts_the_wait_again() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    shared.polls.fetch_add(1, Ordering::Relaxed);
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert!(matches!(
        client_pause(&source, 0),
        Some(EnginePause::Due { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}
