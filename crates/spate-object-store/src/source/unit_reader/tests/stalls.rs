use super::*;

/// On a seeded run, a stall on a held lane's partition fails the unit
/// back to the feed with the sink's reason, and the next poll revokes the
/// lane. A partition the reader does not hold is skipped.
#[test]
fn a_seeded_run_fails_back_a_unit_on_a_stalled_partition() {
    let (mut reader, script, rt) = reader();
    end_with(&mut reader, &rt, job_end::Finish::Seeded);
    start(&mut reader);
    let (p, receipt, _tracker) = hold_one(&mut reader, &script);
    reader.stalled(&[PartitionId(p.0 + 1), p]);
    assert_eq!(lanes_revoked(poll(&mut reader)), [LaneId(p.0)]);
    assert_eq!(script.failed(), [(receipt, SINK_FAILED.to_owned())]);
    assert!(reader.deliveries.is_empty() && reader.lanes.is_empty());
}

/// A stall fails back only the units on the partitions it names: a unit
/// whose batches the sink wrote stays held.
#[test]
fn a_unit_off_the_stalled_partitions_stays_held() {
    let (mut reader, script, rt) = reader();
    end_with(&mut reader, &rt, job_end::Finish::Seeded);
    start(&mut reader);
    let (p, receipt, _tracker) = hold_one(&mut reader, &script);
    let (q, _other, _tracker) = hold_one(&mut reader, &script);
    reader.stalled(&[p]);
    assert_eq!(lanes_revoked(poll(&mut reader)), [LaneId(p.0)]);
    assert_eq!(script.failed(), [(receipt, SINK_FAILED.to_owned())]);
    assert!(reader.lanes.contains_key(&q));
}

/// A unit already failing back keeps its first reason when its partition
/// stalls too, and is failed once. A unit named after it in the same call
/// fails back too.
#[test]
fn a_failing_unit_keeps_its_reason_on_a_stall() {
    let (mut reader, script, rt) = reader();
    end_with(&mut reader, &rt, job_end::Finish::Seeded);
    start(&mut reader);
    let (p, receipt, _tracker) = hold_one(&mut reader, &script);
    let (q, other, _tracker) = hold_one(&mut reader, &script);
    let d = delivery_of(&reader, p);
    reader.deliveries.get_mut(&d).unwrap().failing = Some("unreadable".into());
    reader.stalled(&[p, q]);
    let mut revoked = lanes_revoked(poll(&mut reader));
    revoked.sort();
    assert_eq!(revoked, [LaneId(p.0), LaneId(q.0)]);
    let mut failed = script.failed();
    failed.sort();
    let mut expected = vec![
        (receipt, "unreadable".to_owned()),
        (other, SINK_FAILED.to_owned()),
    ];
    expected.sort();
    assert_eq!(failed, expected);
}

/// Off a seeded run a stall leaves the unit held, for
/// `checkpoint.stalled_fail_after` to fail the run and replay it: on a
/// continuous run with no end check, and on a solo run.
#[test]
fn a_stall_off_a_seeded_run_leaves_the_unit_held() {
    for solo in [false, true] {
        let (mut reader, script, rt) = reader();
        if solo {
            end_solo(&mut reader, &rt);
        }
        start(&mut reader);
        let (p, _receipt, _tracker) = hold_one(&mut reader, &script);
        reader.stalled(&[p]);
        poll(&mut reader);
        assert_eq!(script.failed(), [], "solo: {solo}");
        assert!(reader.lanes.contains_key(&p), "solo: {solo}");
    }
}
