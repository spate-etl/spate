//! Contract tests for the spate-test mocks, driven the way a pipeline
//! runtime (or a framework user's test) drives them.

use spate_core::checkpoint::Checkpointer;
use spate_core::clock::tokio::{Stopwatch, SystemClock};
use spate_core::deser::Deserializer;
use spate_core::error::{DeserErrorKind, ErrorClass};
use spate_core::framing::FramingContract;
use spate_core::record::{Flow, PartitionId, RawPayload};
use spate_core::sink::{ChunkEncoder, ProbeRound, SealedBatch, ShardWriter, SinkBundle};
use spate_core::source::{LaneId, PayloadBatch, Source, SourceCtx, SourceEvent, SourceLane};
use spate_test::{
    EmitCollector, ReplicaTag, ScriptedResult, TestDeserializer, TestEncoder, WriteOutcome,
    ack_ref, capture_sink, capture_writer, decode_rows, raw_payload, record, scripted_source,
};
use std::time::Duration;

const P0: PartitionId = PartitionId(0);
const P1: PartitionId = PartitionId(7);
const L0: LaneId = LaneId(0);
const L1: LaneId = LaneId(1);

fn opened_source() -> (
    spate_test::ScriptedSource,
    spate_test::SourceScript,
    Checkpointer,
) {
    let mut cp = Checkpointer::new();
    let (mut source, handle) = scripted_source();
    source.open(SourceCtx::new(cp.handle())).unwrap();
    cp.begin_epoch(&[P0, P1], 1);
    (source, handle, cp)
}

fn assigned_lanes(
    source: &mut spate_test::ScriptedSource,
    handle: &spate_test::SourceScript,
    lanes: &[(LaneId, PartitionId)],
) -> Vec<spate_test::ScriptedLane> {
    handle.assign_lanes(lanes);
    match source.poll_events(Duration::from_millis(100)).unwrap() {
        SourceEvent::LanesAssigned(lanes) => lanes,
        other => panic!("expected assignment, got {other:?}"),
    }
}

#[test]
fn assignment_event_delivers_configured_lanes() {
    let (mut source, handle, _cp) = opened_source();
    assert!(handle.is_open());
    let lanes = assigned_lanes(&mut source, &handle, &[(L0, P0), (L1, P1)]);
    assert_eq!(lanes.len(), 2);
    assert_eq!(lanes[0].id(), L0);
    assert_eq!(lanes[0].partition(), P0);
    assert_eq!(lanes[1].id(), L1);
    assert_eq!(lanes[1].partition(), P1);
}

#[test]
fn poll_events_times_out_to_idle() {
    let (mut source, _handle, _cp) = opened_source();
    match source.poll_events(Duration::from_millis(10)).unwrap() {
        SourceEvent::Idle => {}
        other => panic!("expected idle, got {other:?}"),
    }
}

#[test]
fn poll_events_before_open_is_a_fatal_error() {
    let (mut source, _handle) = scripted_source();
    let Err(err) = source.poll_events(Duration::ZERO) else {
        panic!("an unopened source yielded an event");
    };
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "poll_events called before open()");
}

#[test]
fn push_poll_yields_monotonic_offsets_keys_and_timestamps() {
    let (mut source, handle, _cp) = opened_source();
    let mut lanes = assigned_lanes(&mut source, &handle, &[(L0, P0), (L1, P1)]);

    assert_eq!(handle.push(P0, Some(b"k0"), b"a"), 0);
    assert_eq!(handle.push_many(P0, [b"b", b"c"]), vec![1, 2]);
    assert_eq!(handle.push_at(P1, None, b"x", Some(999)), 0);

    let mut batch = lanes[0]
        .poll(512, Duration::from_millis(100))
        .unwrap()
        .unwrap();
    let first = batch.next_payload().unwrap();
    assert_eq!(first.bytes, b"a");
    assert_eq!(first.key, Some(&b"k0"[..]));
    assert_eq!(first.offset, 0);
    assert_eq!(first.timestamp_ms, 0, "default timestamp is the offset");
    assert_eq!(batch.next_payload().unwrap().offset, 1);
    assert_eq!(batch.next_payload().unwrap().offset, 2);
    assert!(batch.next_payload().is_none());
    drop(batch);

    let mut batch = lanes[1]
        .poll(512, Duration::from_millis(100))
        .unwrap()
        .unwrap();
    let only = batch.next_payload().unwrap();
    assert_eq!(only.partition, P1);
    assert_eq!(only.timestamp_ms, 999);
}

#[test]
fn max_records_bounds_each_batch() {
    let (mut source, handle, _cp) = opened_source();
    let mut lanes = assigned_lanes(&mut source, &handle, &[(L0, P0)]);
    handle.push_many(P0, [&b"1"[..], b"2", b"3", b"4", b"5"]);

    let mut seen = Vec::new();
    while let Some(mut batch) = lanes[0].poll(2, Duration::ZERO).unwrap() {
        for raw in spate_test::drain_batch(&mut batch, 2) {
            seen.push(raw.offset);
        }
    }
    assert_eq!(seen, vec![0, 1, 2, 3, 4]);
}

#[test]
fn ack_round_trip_advances_checkpointer_watermark() {
    let (mut source, handle, mut cp) = opened_source();
    let mut lanes = assigned_lanes(&mut source, &handle, &[(L0, P0)]);
    handle.push_many(P0, [&b"1"[..], b"2", b"3", b"4"]);

    // Two batches; drop them out of order. The watermark stays contiguous.
    let batch1 = lanes[0].poll(2, Duration::ZERO).unwrap().unwrap();
    let ack1 = batch1.ack().clone();
    ack1.accept_for_test();
    drop(batch1);
    let batch2 = lanes[0].poll(2, Duration::ZERO).unwrap().unwrap();
    let ack2 = batch2.ack().clone();
    ack2.accept_for_test();
    drop(batch2);

    drop(ack2); // second batch resolves first
    cp.drain();
    assert_eq!(cp.take_watermarks(), vec![], "gap: batch 1 outstanding");

    drop(ack1);
    cp.drain();
    let marks = cp.take_watermarks();
    assert_eq!(marks, vec![(P0, 4)], "offsets 0..=3 all acknowledged");

    source.commit(&marks).unwrap();
    assert_eq!(handle.committed(), vec![(P0, 4)]);
    assert_eq!(handle.last_committed(P0), Some(4));
}

#[test]
fn failed_ack_stalls_the_watermark() {
    let (mut source, handle, mut cp) = opened_source();
    let mut lanes = assigned_lanes(&mut source, &handle, &[(L0, P0)]);
    handle.push(P0, None, b"poison");

    let batch = lanes[0].poll(16, Duration::ZERO).unwrap().unwrap();
    batch.ack().accept_for_test();
    batch.ack().fail();
    drop(batch);
    cp.drain();
    assert_eq!(cp.take_watermarks(), vec![]);
    assert_eq!(cp.stalled_partitions().len(), 1);
}

#[test]
fn pause_is_honored_and_resume_wakes() {
    let (mut source, handle, _cp) = opened_source();
    let mut lanes = assigned_lanes(&mut source, &handle, &[(L0, P0)]);
    handle.push(P0, None, b"queued");

    source.pause(&[L0]).unwrap();
    assert_eq!(handle.paused_lanes(), vec![L0]);
    assert!(
        lanes[0]
            .poll(16, Duration::from_millis(10))
            .unwrap()
            .is_none(),
        "paused lane yields nothing"
    );

    source.resume(&[L0]).unwrap();
    assert!(handle.paused_lanes().is_empty());
    assert!(lanes[0].poll(16, Duration::ZERO).unwrap().is_some());
}

#[test]
fn revoke_probe_tracks_arrivals() {
    let (mut source, handle, _cp) = opened_source();
    let _lanes = assigned_lanes(&mut source, &handle, &[(L0, P0), (L1, P1)]);

    let probe = handle.revoke_lanes(&[L0, L1]);
    assert!(!probe.completed());
    assert_eq!(probe.remaining(), 2);

    let SourceEvent::LanesRevoked { lanes, barrier } =
        source.poll_events(Duration::from_millis(100)).unwrap()
    else {
        panic!("expected revocation");
    };
    assert_eq!(lanes, vec![L0, L1]);
    barrier.arrive(); // one arrival per revoked lane
    assert!(!probe.completed());
    barrier.arrive();
    assert!(probe.completed());
    probe.wait(spate_test::HANG);
}

#[test]
fn flush_commits_is_counted() {
    let (mut source, handle, _cp) = opened_source();
    assert_eq!(handle.flush_commits_calls(), 0);
    source.flush_commits().unwrap();
    source.flush_commits().unwrap();
    assert_eq!(handle.flush_commits_calls(), 2);
}

#[test]
#[should_panic(expected = "already active")]
fn assigning_a_duplicate_lane_panics() {
    let (mut source, handle, _cp) = opened_source();
    let _lanes = assigned_lanes(&mut source, &handle, &[(L0, P0)]);
    handle.assign_lanes(&[(L0, P1)]);
}

#[test]
#[should_panic(expected = "not active")]
fn revoking_an_unknown_lane_panics() {
    let (_source, handle, _cp) = opened_source();
    let _ = handle.revoke_lanes(&[LaneId(42)]);
}

#[test]
#[should_panic(expected = "not active")]
fn pausing_an_unknown_lane_panics() {
    let (mut source, _handle, _cp) = opened_source();
    source.pause(&[LaneId(42)]).unwrap();
}

// ---- sink mocks ----

fn sealed(token: &str, payload: &[u8]) -> SealedBatch {
    SealedBatch {
        frames: vec![bytes::Bytes::copy_from_slice(payload)],
        rows: 1,
        bytes: payload.len() as u64,
        dedup_token: token.to_owned(),
    }
}

#[tokio::test]
async fn unscripted_writes_succeed_and_are_captured() {
    let (writer, script) = capture_writer();
    let ep = ReplicaTag {
        shard: 3,
        replica: 1,
    };
    writer
        .write_batch(&ep, &sealed("t-1", b"abc"))
        .await
        .unwrap();

    let writes = script.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].shard, 3);
    assert_eq!(writes[0].replica, 1);
    assert_eq!(writes[0].rows, 1);
    assert_eq!(writes[0].bytes, 3);
    assert_eq!(writes[0].dedup_token, "t-1");
    assert_eq!(writes[0].payload, b"abc");
}

#[tokio::test]
async fn endpoint_scripts_take_precedence_over_global_fifo() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::retryable("global"));
    script.enqueue_for(0, 0, WriteOutcome::fatal("endpoint"));

    let ep00 = ReplicaTag {
        shard: 0,
        replica: 0,
    };
    let ep01 = ReplicaTag {
        shard: 0,
        replica: 1,
    };

    let err = writer
        .write_batch(&ep00, &sealed("a", b""))
        .await
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "endpoint");

    let err = writer
        .write_batch(&ep01, &sealed("b", b""))
        .await
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert_eq!(err.reason(), "global");

    // Scripts exhausted: back to the default success.
    writer.write_batch(&ep00, &sealed("c", b"")).await.unwrap();
    assert_eq!(script.writes().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn delays_run_on_tokio_time() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().with_delay(Duration::from_secs(30)));
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };

    let started = Stopwatch::start(&SystemClock);
    writer.write_batch(&ep, &sealed("slow", b"")).await.unwrap();
    assert_eq!(
        started.elapsed(&SystemClock),
        Duration::from_secs(30),
        "paused clock advanced by the delay"
    );
}

/// Poll `fut` once and report what it returned.
async fn poll_once<F: std::future::Future>(
    mut fut: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(fut.as_mut().poll(cx))).await
}

/// Pins that a held write stays open across any amount of tokio time until
/// the script releases it, that a release reaches only the writes held when
/// it was called, and that each write reads `Pending` until it resolves.
#[tokio::test(start_paused = true)]
async fn a_held_write_resolves_only_when_released() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().held());
    script.enqueue_global(WriteOutcome::retryable("later").held());
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };

    let first_batch = sealed("held-1", b"");
    let mut first = std::pin::pin!(writer.write_batch(&ep, &first_batch));
    assert!(poll_once(first.as_mut()).await.is_pending());
    assert_eq!(script.held_writes(), 1);
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert!(
        poll_once(first.as_mut()).await.is_pending(),
        "time does not release a held write"
    );
    assert_eq!(script.writes()[0].result, ScriptedResult::Pending);

    script.release_writes();
    first.await.unwrap();
    assert_eq!(script.held_writes(), 0);
    assert_eq!(script.writes()[0].result, ScriptedResult::Ok);

    let second_batch = sealed("held-2", b"");
    let mut second = std::pin::pin!(writer.write_batch(&ep, &second_batch));
    assert!(
        poll_once(second.as_mut()).await.is_pending(),
        "an earlier release does not reach a later hold"
    );
    assert_eq!(script.writes()[1].result, ScriptedResult::Pending);
    script.release_writes();
    assert!(
        second.await.is_err(),
        "the scripted result follows the hold"
    );
    let writes = script.writes();
    assert_eq!(writes.len(), 2);
    assert_eq!(
        writes[1].result,
        ScriptedResult::Retryable("later".to_owned())
    );
}

/// Pins that a delayed write reads `Pending` for its whole delay and its
/// scripted result once it returns.
#[tokio::test(start_paused = true)]
async fn a_delayed_write_reads_as_pending_until_its_delay_ends() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().with_delay(Duration::from_secs(30)));
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };
    let batch = sealed("slow", b"");
    let mut write = std::pin::pin!(writer.write_batch(&ep, &batch));
    assert!(poll_once(write.as_mut()).await.is_pending());
    assert_eq!(script.writes()[0].result, ScriptedResult::Pending);
    tokio::time::advance(Duration::from_secs(30) - Duration::from_millis(1)).await;
    assert!(poll_once(write.as_mut()).await.is_pending());
    assert_eq!(
        script.writes()[0].result,
        ScriptedResult::Pending,
        "a write still in its delay read as resolved"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    write.await.unwrap();
    assert_eq!(script.writes()[0].result, ScriptedResult::Ok);
}

/// Pins that writes resolving out of start order each record their own
/// result, in the order they started.
#[tokio::test(start_paused = true)]
async fn writes_resolving_out_of_order_keep_their_own_results() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().with_delay(Duration::from_secs(30)));
    script.enqueue_global(WriteOutcome::retryable("r"));
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };
    let slow_batch = sealed("slow", b"");
    let fast_batch = sealed("fast", b"");
    let mut slow = std::pin::pin!(writer.write_batch(&ep, &slow_batch));
    assert!(poll_once(slow.as_mut()).await.is_pending());
    assert!(writer.write_batch(&ep, &fast_batch).await.is_err());
    let writes = script.writes();
    assert_eq!(writes[0].dedup_token, "slow");
    assert_eq!(writes[0].result, ScriptedResult::Pending);
    assert_eq!(writes[1].result, ScriptedResult::Retryable("r".to_owned()));
    tokio::time::advance(Duration::from_secs(30)).await;
    slow.await.unwrap();
    let writes = script.writes();
    assert_eq!(writes[0].result, ScriptedResult::Ok);
    assert_eq!(writes[1].result, ScriptedResult::Retryable("r".to_owned()));
}

fn pending_outcome() -> WriteOutcome {
    let mut outcome = WriteOutcome::ok();
    outcome.result = ScriptedResult::Pending;
    outcome
}

/// Pins that `enqueue_global` refuses an outcome scripted to resolve as
/// `Pending`, at the call that scripts it.
#[test]
#[should_panic(expected = "cannot be scripted to resolve as Pending")]
fn enqueue_global_refuses_a_pending_outcome() {
    capture_writer().1.enqueue_global(pending_outcome());
}

/// Pins that `enqueue_for` refuses an outcome scripted to resolve as
/// `Pending`, at the call that scripts it.
#[test]
#[should_panic(expected = "cannot be scripted to resolve as Pending")]
fn enqueue_for_refuses_a_pending_outcome() {
    capture_writer().1.enqueue_for(0, 0, pending_outcome());
}

/// The capture sink's probe passes while each shard has a replica that
/// answers.
#[tokio::test]
async fn probe_passes_with_a_failing_replica() {
    let (sink, script) = capture_sink(2, 2);
    script.fail_probe(0, 1, "replica down");
    let probe = sink.into_parts().probe.expect("the bundle carries a probe");
    probe(ProbeRound::unreported())
        .await
        .expect("shard 0 has replica 0-0");
}

/// The capture sink's probe fails a shard with no replica that answers,
/// naming the shard and a failing replica by the label its metrics use.
#[tokio::test]
async fn probe_names_the_shard_and_the_replica() {
    let (sink, script) = capture_sink(2, 2);
    script.fail_probe(0, 0, "replica down");
    script.fail_probe(0, 1, "replica down");
    let parts = sink.into_parts();
    assert_eq!(parts.replica_labels[0][1], "capture-0-1");
    let err = parts.probe.expect("the bundle carries a probe")(ProbeRound::unreported())
        .await
        .expect_err("shard 0 has no replica that answers");
    let reason = err.reason();
    assert!(
        reason == "shard 0 has no replica that answers; replica capture-0-0: replica down"
            || reason == "shard 0 has no replica that answers; replica capture-0-1: replica down",
        "{reason}"
    );
}

#[tokio::test]
async fn probes_fail_and_heal() {
    let (writer, script) = capture_writer();
    let ep = ReplicaTag {
        shard: 1,
        replica: 0,
    };
    writer.probe(&ep).await.unwrap();
    script.fail_probe(1, 0, "replica down");
    let err = writer.probe(&ep).await.unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert_eq!(err.reason(), "replica down");
    script.heal_probe(1, 0);
    writer.probe(&ep).await.unwrap();
}

// ---- encoder / deserializer / collector ----

#[test]
fn encoder_round_trips_rows() {
    let mut buf = bytes::BytesMut::new();
    for payload in [&b"one"[..], b"", b"three"] {
        TestEncoder
            .encode(&record(payload.to_vec()), &mut buf)
            .unwrap();
    }
    assert_eq!(
        decode_rows(&buf),
        vec![b"one".to_vec(), Vec::new(), b"three".to_vec()]
    );
}

#[test]
#[should_panic(expected = "truncated")]
fn decode_rows_panics_on_truncation() {
    let mut buf = bytes::BytesMut::new();
    TestEncoder
        .encode(&record(b"whole".to_vec()), &mut buf)
        .unwrap();
    let _ = decode_rows(&buf[..buf.len() - 1]);
}

#[test]
fn deserializer_modes() {
    let ack = ack_ref();
    let raw = RawPayload::new(b"a,b,,c", PartitionId(0), 5, 5);

    let mut out = EmitCollector::new();
    TestDeserializer::passthrough()
        .deserialize(&raw, &ack, &mut out)
        .unwrap();
    assert_eq!(out.payloads(), vec![b"a,b,,c".to_vec()]);
    assert_eq!(out.records[0].meta.offset, 5, "meta flows through");

    let mut out = EmitCollector::new();
    TestDeserializer::split_on(b',')
        .deserialize(&raw, &ack, &mut out)
        .unwrap();
    assert_eq!(
        out.payloads(),
        vec![b"a".to_vec(), b"b".to_vec(), Vec::new(), b"c".to_vec()],
        "empty segments are emitted"
    );

    let mut out = EmitCollector::new();
    let err = TestDeserializer::fail_on_prefix(&b"a,"[..])
        .deserialize(&raw, &ack, &mut out)
        .unwrap_err();
    assert!(err.to_string().contains("test marker"));
    assert!(out.records.is_empty());
}

/// The answer `deser` gives `payload`, and the payloads it emitted.
fn answer(
    deser: &mut TestDeserializer,
    payload: &[u8],
) -> (Result<(), DeserErrorKind>, Vec<Vec<u8>>) {
    let mut out = EmitCollector::new();
    let result = deser
        .deserialize(&raw_payload(payload), &ack_ref(), &mut out)
        .map_err(|e| e.kind());
    (result, out.payloads())
}

/// A marked payload fails with `Fatal` and the marker in its reason, before
/// anything is emitted, and any other payload passes through.
#[test]
fn fatal_on_prefix_fails_a_marked_payload_before_emitting() {
    let mut deser = TestDeserializer::fatal_on_prefix(&b"fatal:"[..]);
    let mut out = EmitCollector::new();
    let err = deser
        .deserialize(&raw_payload(b"fatal:row"), &ack_ref(), &mut out)
        .unwrap_err();
    assert_eq!(err.kind(), DeserErrorKind::Fatal);
    assert_eq!(
        err.reason(),
        "payload starts with test marker [102, 97, 116, 97, 108, 58]"
    );
    assert!(out.records.is_empty());
    assert_eq!(answer(&mut deser, b"row"), (Ok(()), vec![b"row".to_vec()]));
    assert_eq!(
        answer(&mut deser, b"fatal:again").0,
        Err(DeserErrorKind::Fatal)
    );
}

/// Marked payloads share the `NotReady` answers, emit nothing while they
/// get one, and pass through once they are spent. Other payloads pass
/// through at once and spend none.
#[test]
fn not_ready_on_prefix_answers_not_ready_then_passes_marked_payloads() {
    const NOT_READY: (Result<(), DeserErrorKind>, Vec<Vec<u8>>) =
        (Err(DeserErrorKind::NotReady), Vec::new());
    let mut deser = TestDeserializer::not_ready_on_prefix(&b"wait:"[..], 2);
    assert_eq!(answer(&mut deser, b"wait:a"), NOT_READY);
    assert_eq!(answer(&mut deser, b"b"), (Ok(()), vec![b"b".to_vec()]));
    assert_eq!(answer(&mut deser, b"wait:a"), NOT_READY);
    assert_eq!(
        answer(&mut deser, b"wait:a"),
        (Ok(()), vec![b"wait:a".to_vec()])
    );
    assert_eq!(
        answer(&mut deser, b"wait:c"),
        (Ok(()), vec![b"wait:c".to_vec()])
    );
}

/// A clone counts its `NotReady` answers apart from the value it was cloned
/// from, starting from what that value had left.
#[test]
fn a_clone_of_not_ready_on_prefix_keeps_its_own_count() {
    let mut original = TestDeserializer::not_ready_on_prefix(&b"wait:"[..], 2);
    let mut fresh = original.clone();
    assert_eq!(
        answer(&mut original, b"wait:a").0,
        Err(DeserErrorKind::NotReady)
    );
    let mut mid_count = original.clone();
    assert_eq!(
        answer(&mut original, b"wait:a").0,
        Err(DeserErrorKind::NotReady)
    );
    assert_eq!(answer(&mut original, b"wait:a").0, Ok(()));

    assert_eq!(
        answer(&mut mid_count, b"wait:a").0,
        Err(DeserErrorKind::NotReady)
    );
    assert_eq!(answer(&mut mid_count, b"wait:a").0, Ok(()));
    for _ in 0..2 {
        assert_eq!(
            answer(&mut fresh, b"wait:a").0,
            Err(DeserErrorKind::NotReady)
        );
    }
    assert_eq!(answer(&mut fresh, b"wait:a").0, Ok(()));
}

#[test]
fn split_on_refuses_a_source_that_frames_each_record() {
    const REFUSAL: &str = "deserializer: TestDeserializer::split_on splits each payload into \
                           records, but the source already frames one record per payload; use \
                           TestDeserializer::passthrough";
    let split = TestDeserializer::split_on(b',');
    let err = split
        .check_source_framing(FramingContract::PerRecord)
        .unwrap_err();
    assert_eq!(err.to_string(), REFUSAL);
    split
        .check_source_framing(FramingContract::WholePayload)
        .unwrap();
    for one in [
        TestDeserializer::passthrough(),
        TestDeserializer::fail_on_prefix(&b"x"[..]),
        TestDeserializer::fatal_on_prefix(&b"x"[..]),
        TestDeserializer::not_ready_on_prefix(&b"x"[..], 1),
    ] {
        one.check_source_framing(FramingContract::PerRecord)
            .unwrap();
        one.check_source_framing(FramingContract::WholePayload)
            .unwrap();
    }
}

#[test]
fn split_on_emits_past_a_blocked_collector() {
    let ack = ack_ref();
    let raw = raw_payload(b"1|2|3|4");
    let mut out = EmitCollector::blocking_after(2);
    TestDeserializer::split_on(b'|')
        .deserialize(&raw, &ack, &mut out)
        .unwrap();
    assert_eq!(out.payloads(), vec![b"1".to_vec(), b"2".to_vec()]);
    assert_eq!(out.rejected, 2);
}

#[test]
fn collector_reports_flow() {
    let mut out = EmitCollector::blocking_after(0);
    use spate_core::deser::EmitRecord;
    assert_eq!(out.emit(record(b"x".to_vec())), Flow::Blocked);
    assert!(out.records.is_empty());
}

/// Pins that a held write dropped before its release no longer counts as
/// held, and stays recorded as `Pending`.
#[tokio::test]
async fn a_dropped_held_write_is_no_longer_held() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().held());
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };
    let batch = sealed("held", b"");
    let mut write = Box::pin(writer.write_batch(&ep, &batch));
    assert!(poll_once(write.as_mut()).await.is_pending());
    assert_eq!(script.held_writes(), 1);
    drop(write);
    assert_eq!(script.held_writes(), 0);
    let writes = script.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].result, ScriptedResult::Pending);
}

/// Pins that a delayed write dropped before its delay ends stays recorded
/// as `Pending`.
#[tokio::test(start_paused = true)]
async fn a_dropped_delayed_write_stays_pending() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().with_delay(Duration::from_secs(30)));
    let ep = ReplicaTag {
        shard: 0,
        replica: 0,
    };
    let batch = sealed("slow", b"");
    let mut write = Box::pin(writer.write_batch(&ep, &batch));
    assert!(poll_once(write.as_mut()).await.is_pending());
    drop(write);
    tokio::time::advance(Duration::from_secs(30)).await;
    let writes = script.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].result, ScriptedResult::Pending);
}

/// A batch holding `rows` as [`TestEncoder`] frames them.
fn sealed_rows(token: &str, rows: &[&str]) -> SealedBatch {
    let mut buf = bytes::BytesMut::new();
    for row in rows {
        TestEncoder
            .encode(&record(row.as_bytes().to_vec()), &mut buf)
            .unwrap();
    }
    sealed(token, &buf)
}

const EP: ReplicaTag = ReplicaTag {
    shard: 0,
    replica: 0,
};

/// Pins that a retried batch gives its rows once, and that a write that
/// failed gives none.
#[tokio::test]
async fn written_rows_leaves_out_failed_writes() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::retryable("down"));
    script.enqueue_global(WriteOutcome::ok());
    script.enqueue_global(WriteOutcome::fatal("refused"));

    let batch = sealed_rows("retried", &["a", "b"]);
    writer.write_batch(&EP, &batch).await.unwrap_err();
    assert!(script.written_rows().is_empty());
    writer.write_batch(&EP, &batch).await.unwrap();
    writer
        .write_batch(&EP, &sealed_rows("refused", &["c"]))
        .await
        .unwrap_err();

    assert_eq!(script.writes().len(), 3);
    assert_eq!(script.written_rows(), ["a", "b"]);
}

/// Pins that a held write gives no rows until it succeeds.
#[tokio::test]
async fn written_rows_leaves_out_a_held_write_until_it_succeeds() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().held());
    let batch = sealed_rows("held", &["a"]);
    let mut write = std::pin::pin!(writer.write_batch(&EP, &batch));
    assert!(poll_once(write.as_mut()).await.is_pending());
    assert_eq!(script.held_writes(), 1);
    assert!(script.written_rows().is_empty());

    script.release_writes();
    write.await.unwrap();
    assert_eq!(script.written_rows(), ["a"]);
}

/// Pins that rows come back in the order their writes started, whatever the
/// order they resolved in and whatever the rows hold.
#[tokio::test]
async fn written_rows_keeps_the_order_the_writes_started() {
    let (writer, script) = capture_writer();
    script.enqueue_global(WriteOutcome::ok().held());
    let first = sealed_rows("first", &["z", "y"]);
    let mut held = std::pin::pin!(writer.write_batch(&EP, &first));
    assert!(poll_once(held.as_mut()).await.is_pending());
    writer
        .write_batch(&EP, &sealed_rows("second", &["a"]))
        .await
        .unwrap();
    script.release_writes();
    held.await.unwrap();

    assert_eq!(script.written_rows(), ["z", "y", "a"]);
}

/// Pins that a payload `written_rows` cannot decode panics in the test alone:
/// the script and its writer still work.
#[tokio::test]
async fn a_payload_written_rows_cannot_decode_leaves_the_script_usable() {
    let (writer, script) = capture_writer();
    let whole = sealed_rows("whole", &["row"]);
    let cut = &whole.frames[0][..whole.frames[0].len() - 1];
    writer.write_batch(&EP, &sealed("cut", cut)).await.unwrap();

    let decoded = std::panic::catch_unwind(|| script.written_rows());
    assert!(decoded.is_err(), "a truncated row decoded");
    writer.write_batch(&EP, &whole).await.unwrap();
    assert_eq!(script.writes().len(), 2);
}
