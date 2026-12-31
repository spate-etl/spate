use super::*;
use crate::source::{framer, testutil};
use std::sync::mpsc as std_mpsc;

/// Pins that a byte-range read plans its next window only after the
/// trim has seen the window in hand, so a read ahead never runs past the
/// owned bytes.
#[tokio::test(start_paused = true)]
async fn a_blocked_ranged_read_stops_at_the_owned_bytes() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", b"aa\nbbbb\ncc\r\n \ndddddd\nee\nfff")]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    // ObjectStart fills the one slot, so the fetcher blocks on the first
    // chunk of the first window.
    let (tx, mut rx) = mpsc::channel(1);
    let mut params = fetcher(store, slice, 2, 4, tx);
    params.range = Some(SplitRange::new(8, 21, b'\n'));
    let task = tokio::spawn(run_fetcher(params));
    park().await;
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Bounded(7, 11), RangeKind::Bounded(11, 15)]
    );
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    assert_eq!(assembled(&msgs)[0].1, b"cc\r\n \ndddddd\n");
    assert_eq!(
        flaky.recorded_ranges(),
        vec![
            RangeKind::Bounded(7, 11),
            RangeKind::Bounded(11, 15),
            RangeKind::Bounded(15, 19),
            RangeKind::Bounded(19, 23),
        ]
    );
}

/// Pins that a bounded GET whose body runs past its range fails the
/// unit once the body passes the range, and hands on none of it.
/// Regression for #1506.
#[tokio::test(start_paused = true)]
async fn a_body_longer_than_its_range_is_not_buffered() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 32][..])]).await);
    flaky.overlong_on = 1;
    flaky.overlong = 8 << 20;
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 16, 16, tx)));
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let handed_on: usize = msgs
        .iter()
        .map(|m| match m {
            ChunkMsg::Chunk(b) => b.len(),
            _ => 0,
        })
        .sum();
    assert_eq!(
        handed_on, 0,
        "the window was handed on as {handed_on} bytes"
    );
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::Undecodable, reason))) =
        msgs.last()
    else {
        panic!("{:?}", debugged(&msgs));
    };
    assert!(
        reason.contains("\"p/a\"") && reason.contains("byte 0") && reason.contains("16 bytes"),
        "{reason}"
    );
}

/// Pins that a single frame one byte longer than its range fails the
/// window with nothing handed on.
#[tokio::test(start_paused = true)]
async fn a_single_frame_past_its_range_is_not_handed_on() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 16][..])]).await);
    flaky.overlong_on = 1;
    flaky.overlong = 1;
    flaky.overlong_joined = true;
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 16, 16, tx)));
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    assert!(
        !msgs.iter().any(|m| matches!(m, ChunkMsg::Chunk(_))),
        "{:?}",
        debugged(&msgs)
    );
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::Undecodable, reason))) =
        msgs.last()
    else {
        panic!("{:?}", debugged(&msgs));
    };
    assert!(
        reason.contains("byte 0") && reason.contains("the 16 bytes requested"),
        "{reason}"
    );
}

/// Pins that a body of exactly its range, split across frames as an HTTP
/// body is, is handed on whole.
#[tokio::test]
async fn an_exact_range_in_several_frames_is_accepted() {
    let frames = [&[b'x'; 6][..], &[b'y'; 6], &[b'z'; 4]].map(|f| Ok(Bytes::copy_from_slice(f)));
    let result = GetResult {
        payload: GetResultPayload::Stream(Box::pin(futures_util::stream::iter(frames))),
        meta: object_store::ObjectMeta {
            location: Path::from("p/a"),
            last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            size: 32,
            e_tag: Some("e".into()),
            version: None,
        },
        range: 0..16,
        attributes: Default::default(),
        extensions: Default::default(),
    };
    let got = bytes_within(result, 16).await.unwrap();
    assert_eq!(got.as_deref(), Some(&b"xxxxxxyyyyyyzzzz"[..]));
}

/// Pins that a body one byte past a later window's range fails that
/// window at its own offset, after the window before it is handed on.
#[tokio::test(start_paused = true)]
async fn a_body_one_byte_past_a_later_range_fails_at_its_offset() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 32][..])]).await);
    flaky.overlong_on = 2;
    flaky.overlong = 1;
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 16, 16, tx)));
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let chunks: Vec<&Bytes> = msgs
        .iter()
        .filter_map(|m| match m {
            ChunkMsg::Chunk(b) => Some(b),
            _ => None,
        })
        .collect();
    assert_eq!(
        chunks,
        [&Bytes::from(vec![b'x'; 16])],
        "{:?}",
        debugged(&msgs)
    );
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::Undecodable, reason))) =
        msgs.last()
    else {
        panic!("{:?}", debugged(&msgs));
    };
    assert!(
        reason.contains("byte 16") && reason.contains("the 16 bytes requested"),
        "{reason}"
    );
}

/// Pins that a bounded read answered with no bytes poisons the unit,
/// where reading the window again would succeed.
#[tokio::test(start_paused = true)]
async fn an_empty_ranged_read_poisons_the_unit() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await);
    flaky.empty_on = 1;
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 0, 4, 8).await;
    assert!(
        matches!(
            msgs.last(),
            Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::Undecodable, reason)))
                if reason.contains("returned no bytes")
        ),
        "{msgs:?}"
    );
}

/// Window sizes and injected failures for one [`read_through_lane`] run.
#[derive(Clone, Copy, Debug)]
struct ReadPlan {
    range_bytes: usize,
    chunk_bytes: usize,
    /// Retryable failures of the first GETs, which read the range's head.
    head_failures: u32,
    /// Retryable failures of the first GETs reaching past the range's end.
    tail_failures: u32,
    /// Cut the first GET's body after this many bytes.
    cut_after: Option<usize>,
}

impl ReadPlan {
    fn windows(range_bytes: usize, chunk_bytes: usize) -> ReadPlan {
        ReadPlan {
            range_bytes,
            chunk_bytes,
            head_failures: 0,
            tail_failures: 0,
            cut_after: None,
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Read `range` of `object` through a fetcher over a [`FlakyStore`] and a
/// lane resuming `resume` records in, returning each emitted record's
/// offset and bytes. Panics if the split poisons.
fn read_through_lane(
    rt: &tokio::runtime::Runtime,
    object: &[u8],
    range: Option<SplitRange>,
    resume: u64,
    plan: ReadPlan,
) -> Vec<(i64, Vec<u8>)> {
    use crate::source::lane::ObjectLane;
    use crate::source::lane_ctx::SplitTracker;
    use crate::source::offset::Position;
    use spate_core::clock::tokio::SystemClock;
    use spate_core::source::SourceLane as _;

    let flaky = FlakyStore {
        cut_after: plan.cut_after.unwrap_or(0),
        fail_past: range.map_or(u64::MAX, |r| r.end),
        ..FlakyStore::new(rt.block_on(seeded(&[("p/big.ndjson", object)])))
    };
    flaky.fail_gets.store(plan.head_failures, Ordering::Relaxed);
    flaky
        .fail_past_gets
        .store(plan.tail_failures, Ordering::Relaxed);
    flaky
        .cut_streams
        .store(u32::from(plan.cut_after.is_some()), Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = rt.block_on(listed(&store));
    let (tx, rx) = mpsc::channel(4);
    let fetcher = spate_core::task::spawn_on(
        "s3-fetcher",
        run_fetcher(FetcherParams {
            split: "s3-test".into(),
            store,
            slice: Arc::new(slice),
            start_ordinal: 0,
            resume_etag: None,
            chunk_bytes: plan.chunk_bytes,
            range_bytes: plan.range_bytes,
            tx,
            pause: Arc::new(AtomicBool::new(false)),
            retry_base: Duration::from_millis(1),
            counters: None,
            range,
            origin: Origin::Lister,
        }),
        rt.handle(),
    );
    let tracker = Arc::new(SplitTracker::new());
    let (poison_tx, poison_rx) = std_mpsc::channel();
    let mut lane = ObjectLane::new(
        spate_core::source::LaneId(0),
        spate_core::record::PartitionId(0),
        rx,
        fetcher,
        rt.handle().clone(),
        Arc::new(SystemClock),
        spate_core::checkpoint::Checkpointer::new().handle(),
        config::ObjectCompression::None,
        Arc::new(testutil::ndjson_framer),
        Some(Position {
            ordinal: 0,
            record: resume,
        }),
        Arc::clone(&tracker),
        poison_tx,
        spate_core::feed::wake_channel().0,
        None,
        None,
    );
    let mut out = Vec::new();
    spate_test::wait_until(
        spate_test::HANG,
        "the lane reaches end of input",
        || match lane
            .poll(1024, Duration::from_millis(20))
            .expect("the lane polls")
        {
            Some(mut batch) => {
                for p in spate_test::drain_batch(&mut batch, 1024) {
                    out.push((p.offset, p.bytes.to_vec()));
                }
                false
            }
            None => {
                if let Ok(report) = poison_rx.try_recv() {
                    panic!("the split poisoned: {}", report.reason);
                }
                tracker.terminal().is_some()
            }
        },
    );
    out
}

fn bytes_of(records: Vec<(i64, Vec<u8>)>) -> Vec<Vec<u8>> {
    records.into_iter().map(|(_, bytes)| bytes).collect()
}

/// The records of `object` framed whole, in one chunk.
fn framed_whole(object: &[u8]) -> Vec<Vec<u8>> {
    let mut framer = framer::ObjectFramer::new(Arc::new(testutil::ndjson_framer));
    framer.begin_object(framer::Codec::Plain).unwrap();
    framer.push_chunk(Bytes::copy_from_slice(object)).unwrap();
    framer.finish_object().unwrap();
    std::iter::from_fn(|| framer.pop_record()).collect()
}

/// Object bytes of short records, `\r\n` endings, whitespace-only lines,
/// lines longer than a whole range, and an optional unterminated final
/// line.
fn arb_lines_object() -> impl proptest::strategy::Strategy<Value = Vec<u8>> {
    use proptest::prelude::*;
    (
        proptest::collection::vec(
            prop_oneof![
                4 => "[a-z]{1,6}".prop_map(|s| format!("{s}\n")),
                1 => "[a-z]{1,6}".prop_map(|s| format!("{s}\r\n")),
                1 => "[ \t]{0,3}".prop_map(|s| format!("{s}\n")),
                1 => "[a-z]{30,60}".prop_map(|s| format!("{s}\n")),
            ],
            1..30,
        ),
        proptest::option::of("[a-z]{1,6}"),
    )
        .prop_map(|(lines, last)| {
            let mut object = lines.concat();
            object.push_str(last.as_deref().unwrap_or_default());
            object.into_bytes()
        })
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(48))]

    /// An object tiled into ranges, each read through the fetcher and a
    /// lane with failures injected in the head and tail windows, yields
    /// the whole object's records exactly once and in order.
    #[test]
    fn ranges_tiling_an_object_emit_each_record_once(
        object in arb_lines_object(),
        pieces in 1u64..10,
        range_bytes in 1usize..32,
        chunk_bytes in 1usize..16,
        head_failures in 0u32..2,
        tail_failures in 0u32..3,
        cut_after in proptest::option::of(0usize..24),
    ) {
        let rt = runtime();
        let size = object.len() as u64;
        let n = pieces.min(size);
        let bound = |i: u64| (u128::from(i) * u128::from(size) / u128::from(n)) as u64;
        let plan = ReadPlan { range_bytes, chunk_bytes, head_failures, tail_failures, cut_after };
        let mut joined = Vec::new();
        for i in 0..n {
            let range = SplitRange::new(bound(i), bound(i + 1), b'\n');
            joined.extend(bytes_of(read_through_lane(&rt, &object, Some(range), 0, plan)));
        }
        proptest::prop_assert_eq!(joined, framed_whole(&object));
    }
}

/// A range read under one window layout, then resumed at every record
/// count under others, emits exactly the records past the resume point at
/// the same offsets. The ranges put a delimiter at `start - 1`, `end - 1`
/// and `end`, include an empty range, one ending at the object's end and
/// one whose head spans several windows, and the layouts put a window edge
/// at `end - 1` and at the object's end.
#[test]
fn a_resumed_range_emits_the_same_tail_under_any_windows() {
    let rt = runtime();
    // Delimiters at 2, 7, 11, 13, 20 and 23; 27 bytes.
    let object = b"aa\nbbbb\ncc\r\n \ndddddd\nee\nfff";
    let ranges = [
        (0, 3),
        (3, 8),
        (3, 7),
        (5, 14),
        (8, 21),
        (15, 20),
        (14, 27),
        (16, 27),
    ];
    let reference = ReadPlan::windows(4, 2);
    let others = [
        ReadPlan {
            head_failures: 1,
            tail_failures: 1,
            ..ReadPlan::windows(5, 3)
        },
        // From byte 7, windows end at 20, `end - 1` of (8, 21).
        ReadPlan::windows(13, 1),
        ReadPlan::windows(64, 64),
    ];
    for (start, end) in ranges {
        let range = Some(SplitRange::new(start, end, b'\n'));
        let full = read_through_lane(&rt, object, range, 0, reference);
        for plan in others {
            for k in 0..=full.len() {
                let resumed = read_through_lane(&rt, object, range, k as u64, plan);
                assert_eq!(
                    resumed,
                    full[k..],
                    "range [{start}, {end}) resumed at {k} under {plan:?}"
                );
            }
        }
    }
    // Spot-check the reference reads against the ownership rule.
    let read = |start, end| {
        bytes_of(read_through_lane(
            &rt,
            object,
            Some(SplitRange::new(start, end, b'\n')),
            0,
            reference,
        ))
    };
    assert_eq!(read(3, 7), vec![b"bbbb".to_vec()]);
    assert_eq!(read(5, 14), vec![b"cc".to_vec()]);
    assert_eq!(read(8, 21), vec![b"cc".to_vec(), b"dddddd".to_vec()]);
    assert!(read(15, 20).is_empty());
    assert_eq!(
        read(14, 27),
        vec![b"dddddd".to_vec(), b"ee".to_vec(), b"fff".to_vec()]
    );
    assert_eq!(read(16, 27), vec![b"ee".to_vec(), b"fff".to_vec()]);
}

/// A ranged read counts the bytes it fetches and trims into
/// `bytes_read`, so with the forwarded bytes the lane counts, the total is
/// every byte read from the store.
#[tokio::test]
async fn a_ranged_read_counts_the_bytes_it_trims() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", b"aa\nbbbb\ncc\r\n \ndddddd\nee\nfff")]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let trimmed = Arc::new(AtomicU64::new(0));
    let (tx, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_fetcher(FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 2,
        range_bytes: 4,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: Some(FetchCounters::from_handles(
            spate_core::metrics::Counter::noop(),
            spate_core::metrics::Counter::from_arc(Arc::clone(&trimmed)),
        )),
        range: Some(SplitRange::new(8, 21, b'\n')),
        origin: Origin::Lister,
    }));
    let mut msgs = Vec::new();
    while let Some(m) = rx.recv().await {
        msgs.push(m);
    }
    task.await.unwrap();
    let forwarded = assembled(&msgs);
    assert_eq!(forwarded[0].1, b"cc\r\n \ndddddd\n");
    let fetched: u64 = flaky
        .recorded_ranges()
        .iter()
        .map(|r| match r {
            RangeKind::Bounded(start, end) => end - start,
            other => panic!("a ranged read issues bounded windows, got {other:?}"),
        })
        .sum();
    assert_eq!(fetched, 16, "windows 7..11, 11..15, 15..19 and 19..23");
    assert_eq!(
        trimmed.load(Ordering::Relaxed) + forwarded[0].1.len() as u64,
        fetched
    );
}
