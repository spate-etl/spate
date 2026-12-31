use super::*;

/// Pins the bound on the committed-offset read: a quarter of
/// `max.poll.interval.ms`, at most 10 s, which librdkafka's 300 s default
/// reaches. The interval counts in each spelling librdkafka takes.
#[test]
fn the_committed_offset_read_is_bounded_by_the_poll_interval() {
    let mut cc = raw_config();
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_secs(10)
    );
    cc.set("max.poll.interval.ms", "6000");
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_millis(1500)
    );
    cc.set("max.poll.interval.ms", "600000");
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_secs(10)
    );
    for spelling in ["8000ms", "0x1F40", "8000.5"] {
        cc.set("max.poll.interval.ms", spelling);
        assert_eq!(
            crate::client::committed_lookup_timeout(&cc),
            Duration::from_secs(2),
            "{spelling}"
        );
    }
}

/// Pins that a revocation's commit runs with the state lock released, and
/// that the revoked partition's buffered units leave the buffer first.
#[test]
fn a_revocation_commits_with_the_lock_released() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1)]);
        for (partition, offset) in [(0, 4), (1, 9)] {
            let receipt = st.tracker.deliver(&tp(partition), offset).unwrap();
            let ready = ready(&core, receipt, offset);
            st.ready.push_back(ready);
        }
    }
    let mut committed = None;
    commit_revoked(&core, &[tp(0)], |points| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the commit"
        );
        committed = Some(offsets(points.to_vec()));
    });
    assert_eq!(committed, Some(vec![(tp(0), 4)]));
    let st = core.lock();
    assert_eq!(st.ready.len(), 1);
    assert_eq!(st.ready[0].receipt, Receipt(2));
}

/// Pins that a position is read with the state lock released, once for each
/// owned partition and for no revoked one, and that what it reads reaches the
/// tracker.
#[test]
fn a_position_is_read_with_the_lock_released() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1), tp(2)]);
        st.tracker.revoke(&[tp(2)]);
    }
    let mut read = Vec::new();
    retire_offsets(&core, |tp| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the read"
        );
        read.push(tp.clone());
        (Offset::Offset(4), -1)
    });
    read.sort();
    assert_eq!(read, [tp(0), tp(1)]);
    let st = core.lock();
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(4));
    assert_eq!(st.tracker.commit_point(&tp(2)), None);
}

/// Pins that the periodic commit runs with the state lock released, and
/// that a failed commit leaves its points to be taken again.
#[test]
fn a_failed_periodic_commit_is_taken_again() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 3).unwrap();
        assert!(st.tracker.acknowledge(receipt));
    }
    commit_moved(&core, |points| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the commit"
        );
        assert_eq!(offsets(points.to_vec()), [(tp(0), 4)]);
        false
    });
    let mut again = None;
    commit_moved(&core, |points| {
        again = Some(offsets(points.to_vec()));
        true
    });
    assert_eq!(again, Some(vec![(tp(0), 4)]));
    commit_moved(&core, |points| panic!("nothing moved: {points:?}"));
}
