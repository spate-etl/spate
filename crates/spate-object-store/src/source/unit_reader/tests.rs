use super::*;
use crate::source::config::ObjectCompression;
use crate::source::lane_ctx::PoisonKind;
use crate::source::s3_source::DEFAULT_RE_ENQUEUE_CAP;
use crate::source::split::{DescriptorObject, SplitDescriptor};
use crate::source::testutil::{scope, source_metrics};
use crate::source::{job_end, split, testutil};
use spate_core::checkpoint::Checkpointer;
use spate_core::clock::tokio::{SystemClock, TestClock};
use spate_core::feed::{Confirmation, Unit};
use spate_core::metrics::render_local;
use spate_core::source::SourceLane as _;
use spate_test::{FeedScript, ScriptedFeed, metric_value, scripted_feed, unique_name};
use std::cell::Cell;
use std::sync::Mutex;

mod end_of_job;
mod feed_answers;
mod lanes;
mod metrics;
mod overwrites;
mod ranges;
mod settling;
mod stalls;
mod stop;
mod units_held;
mod unreadable;

const OBJECTS_FAILED: &str = "spate_s3_source_objects_failed_total";

const REMAINING_OBJECTS: &str = "spate_s3_source_remaining_objects";

/// The range target of every reader here: an object of `n * TARGET`
/// bytes with an ETag is read in `n` ranges.
const TARGET: u64 = 100;

/// A reader over `feed` holding at most `units_held` lanes and idle
/// units. The runtime is never driven, so a fetcher spawned for a lane
/// this reader opens never runs.
fn reader_over(
    feed: Arc<dyn Feed>,
    units_held: Option<usize>,
    metrics: Option<S3SourceMetrics>,
) -> (UnitReader, tokio::runtime::Runtime) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let store = Arc::new(object_store::memory::InMemory::new());
    let parts = lane_parts(store, rt.handle(), metrics);
    let units_held = units_held.map(|n| NonZeroUsize::new(n).unwrap());
    (UnitReader::new(feed, parts, scope(), units_held, None), rt)
}

/// The parts a reader opens its lanes with: `store`, a runtime for the fetchers,
/// the system clock, and NDJSON objects read in ranges of [`TARGET`] bytes.
fn lane_parts(
    store: Arc<dyn object_store::ObjectStore>,
    handle: &tokio::runtime::Handle,
    metrics: Option<S3SourceMetrics>,
) -> LaneParts {
    LaneParts {
        store,
        handle: handle.clone(),
        clock: Arc::new(SystemClock),
        issuer: Checkpointer::new().handle(),
        make_framer: Arc::new(testutil::ndjson_framer),
        packing: Packing {
            target_bytes: TARGET,
            compression: ObjectCompression::Auto,
            delimiter: Some(b'\n'),
        },
        chunk_bytes: 1 << 16,
        range_bytes: 1 << 16,
        retry_base: Duration::from_millis(1),
        metrics,
        re_enqueue_cap: DEFAULT_RE_ENQUEUE_CAP,
    }
}

/// A reader over a scripted feed with the default `units_held`.
fn reader() -> (UnitReader, FeedScript, tokio::runtime::Runtime) {
    let (feed, script) = scripted_feed();
    let (reader, rt) = reader_over(Arc::new(feed), None, None);
    (reader, script, rt)
}

/// A reader over a scripted feed holding at most `units_held`.
fn reader_holding(units_held: usize) -> (UnitReader, FeedScript, tokio::runtime::Runtime) {
    let (feed, script) = scripted_feed();
    let (reader, rt) = reader_over(Arc::new(feed), Some(units_held), None);
    (reader, script, rt)
}

/// A reader over a scripted feed that hands back, with the default
/// `units_held`.
fn stopping_reader() -> (UnitReader, FeedScript, tokio::runtime::Runtime) {
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    let (reader, rt) = reader_over(Arc::new(feed), None, None);
    (reader, script, rt)
}

/// A [`Feed`] over a scripted feed whose `receive`, `acknowledge` and
/// `fail` answer the error kind set for them, without reaching the
/// script, and whose `hand_back` answers the kind set for one receipt.
/// It records the `max` of every `receive`. Its `fail` can also run a hook,
/// which places what a lane thread does at that point of the sweep.
struct RefusingFeed {
    inner: ScriptedFeed,
    receives: Mutex<Vec<usize>>,
    receive: Mutex<Option<FeedErrorKind>>,
    acknowledge: Mutex<Option<FeedErrorKind>>,
    fail: Mutex<Option<FeedErrorKind>>,
    hand_back: Mutex<Option<(Receipt, FeedErrorKind)>>,
    /// Runs once, inside the next `fail`, before the feed answers it.
    during_fail: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl RefusingFeed {
    fn new(inner: ScriptedFeed) -> RefusingFeed {
        RefusingFeed {
            inner,
            receives: Mutex::new(Vec::new()),
            receive: Mutex::new(None),
            acknowledge: Mutex::new(None),
            fail: Mutex::new(None),
            hand_back: Mutex::new(None),
            during_fail: Mutex::new(None),
        }
    }

    fn answer(kind: &Mutex<Option<FeedErrorKind>>) -> Result<(), FeedError> {
        match *kind.lock().unwrap() {
            Some(kind) => Err(FeedError::new(kind, "refused by the test")),
            None => Ok(()),
        }
    }
}

impl Feed for RefusingFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }

    fn set_waker(&self, waker: FeedWaker) {
        self.inner.set_waker(waker);
    }

    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.receives.lock().unwrap().push(max);
        RefusingFeed::answer(&self.receive)?;
        self.inner.receive(max)
    }

    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.inner.renew(receipt)
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        RefusingFeed::answer(&self.acknowledge)?;
        self.inner.acknowledge(receipt)
    }

    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        if let Some(hook) = self.during_fail.lock().unwrap().take() {
            hook();
        }
        RefusingFeed::answer(&self.fail)?;
        self.inner.fail(receipt, reason)
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        self.inner.publish(unit)
    }

    fn read_depth(&self, of: spate_core::feed::DepthOf) -> Option<spate_core::feed::DepthReading> {
        self.inner.read_depth(of)
    }

    fn hands_back(&self) -> bool {
        self.inner.hands_back()
    }

    fn stop_receiving(&self) {
        self.inner.stop_receiving();
    }

    fn hand_back(&self, receipt: Receipt) -> Result<(), FeedError> {
        if let Some((refused, kind)) = *self.hand_back.lock().unwrap()
            && refused == receipt
        {
            return Err(FeedError::new(kind, "refused by the test"));
        }
        self.inner.hand_back(receipt)
    }

    fn close(&self, within: Duration) -> Option<Confirmation> {
        self.inner.close(within)
    }
}

thread_local! {
    /// The GETs [`failing_get`] answered on this thread.
    static FAILED_GETS: Cell<u32> = const { Cell::new(0) };
}

/// Fails every GET, and counts it in [`FAILED_GETS`].
fn failing_get(
    _: &object_store::path::Path,
) -> Option<object_store::Result<object_store::GetResult>> {
    FAILED_GETS.set(FAILED_GETS.get() + 1);
    Some(Err(object_store::Error::Generic {
        store: "test",
        source: "injected get failure".into(),
    }))
}

/// Give `reader` a store that fails every GET, with a first backoff of up
/// to a second. Its fetchers run on the paused runtime returned. A test that
/// drives that runtime on its own thread reads their GETs in
/// [`FAILED_GETS`], counted from 0.
fn fail_every_get(reader: &mut UnitReader) -> tokio::runtime::Runtime {
    FAILED_GETS.set(0);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    reader.parts.store = Arc::new(testutil::HookStore {
        get: Some(failing_get),
        ..testutil::HookStore::default()
    });
    reader.parts.handle = rt.handle().clone();
    reader.parts.retry_base = Duration::from_secs(1);
    rt
}

/// Give `reader` the end check of a solo run whose lister has finished:
/// the job ends on the first poll that finds the reader holding nothing
/// and the feed empty.
fn end_solo(reader: &mut UnitReader, rt: &tokio::runtime::Runtime) {
    end_with(reader, rt, job_end::Finish::Solo { finished: true });
}

/// Give `reader` the end check `finish` names, on a frozen clock.
fn end_with(reader: &mut UnitReader, rt: &tokio::runtime::Runtime, finish: job_end::Finish) {
    let mut end = JobEnd::new(
        finish,
        TestClock::frozen(),
        rt.handle().clone(),
        spate_core::source::StopSignal::default(),
    );
    end.set_waker(reader.waker.clone());
    reader.end = Some(end);
}

/// Receive one scripted unit and hold it with one lane, as `open` does,
/// returning the lane's partition, the receipt and the tracker the lane
/// would report end-of-input on.
fn hold_one(
    reader: &mut UnitReader,
    script: &FeedScript,
) -> (PartitionId, Receipt, Arc<SplitTracker>) {
    let receipt = script.deliver(Unit::new("u", b"unused".to_vec()));
    let delivery = reader.feed.receive(1).unwrap().pop().unwrap();
    let d = reader.next_delivery;
    reader.next_delivery += 1;
    let partition = PartitionId(reader.next_lane);
    reader.next_lane += 1;
    let tracker = Arc::new(SplitTracker::new());
    reader.deliveries.insert(
        d,
        HeldUnit {
            receipt: delivery.receipt,
            unit: delivery.unit.id,
            pending: VecDeque::new(),
            lanes: BTreeSet::from([partition]),
            failing: None,
            overwritten: BTreeMap::new(),
        },
    );
    reader.lanes.insert(
        partition,
        LaneState {
            delivery: d,
            lane: LaneId(partition.0),
            pause: Arc::new(AtomicBool::new(false)),
            tracker: Arc::clone(&tracker),
            last_committed: None,
            hinted: false,
            re_enqueues: 0,
            members: 1,
        },
    );
    (partition, receipt, tracker)
}

/// A descriptor's entry for `data/{key}`.
fn object(key: &str, size: u64, etag: Option<&str>) -> DescriptorObject {
    DescriptorObject {
        key: format!("data/{key}"),
        size,
        etag: etag.map(Into::into),
        last_modified_ms: 1,
    }
}

/// A unit whose body is a descriptor naming `objects`, each read whole.
fn whole_unit(id: impl Into<String>, objects: Vec<DescriptorObject>) -> Unit {
    Unit::new(id, SplitDescriptor::new(objects).encode().unwrap())
}

/// A unit whose body is a descriptor naming one object, `data/object-{i}`.
fn descriptor_unit(i: usize) -> Unit {
    whole_unit(
        format!("unit-{i}"),
        vec![object(&format!("object-{i}"), 1, None)],
    )
}

/// A whole-object unit over `data/{name}.ndjson`, which has an ETag and is
/// read in `ranges` ranges.
fn ranged_unit(name: &str, ranges: u64) -> Unit {
    let etag = format!("\"etag-{name}\"");
    let object = object(&format!("{name}.ndjson"), ranges * TARGET, Some(&etag));
    whole_unit(name, vec![object])
}

fn poll(reader: &mut UnitReader) -> SourceEvent<ObjectLane> {
    reader.poll_events(Duration::ZERO).unwrap()
}

/// Take the reader past its first poll, which assigns no lane.
fn start(reader: &mut UnitReader) {
    let first = poll(reader);
    assert!(matches!(first, SourceEvent::LanesAssigned(ref l) if l.is_empty()));
}

fn lanes_added(event: SourceEvent<ObjectLane>) -> Vec<ObjectLane> {
    match event {
        SourceEvent::LanesAdded(lanes) => lanes,
        other => panic!("expected LanesAdded, got {other:?}"),
    }
}

fn lanes_retired(event: SourceEvent<ObjectLane>) -> Vec<LaneId> {
    match event {
        SourceEvent::LanesRetired { lanes } => lanes,
        other => panic!("expected LanesRetired, got {other:?}"),
    }
}

fn lanes_revoked(event: SourceEvent<ObjectLane>) -> Vec<LaneId> {
    match event {
        SourceEvent::LanesRevoked { lanes, .. } => lanes,
        other => panic!("expected LanesRevoked, got {other:?}"),
    }
}

fn assert_idle(event: SourceEvent<ObjectLane>) {
    assert!(
        matches!(event, SourceEvent::Idle),
        "expected Idle, got {event:?}"
    );
}

/// Decide end-of-input for the lane on `partition` at `terminal`, and
/// commit `terminal` for it.
fn finish(reader: &mut UnitReader, partition: PartitionId, terminal: i64) {
    reader.lanes[&partition].tracker.set_terminal(terminal);
    reader.commit(&[(partition, terminal)]).unwrap();
}

fn partitions(lanes: &[ObjectLane]) -> Vec<PartitionId> {
    lanes.iter().map(ObjectLane::partition).collect()
}

/// The delivery the lane on `partition` reads a part of.
fn delivery_of(reader: &UnitReader, partition: PartitionId) -> u32 {
    reader.lanes[&partition].delivery
}

/// Reads `spate_s3_source_remaining_objects` for the pipeline `pipeline` from
/// `rendered`.
fn remaining_objects(rendered: &str, pipeline: &str) -> f64 {
    metric_value(rendered, REMAINING_OBJECTS, &[("pipeline", pipeline)])
        .expect("the gauge is registered")
}

/// A poison report of `kind` for the lane on `partition`.
fn report_poison(reader: &UnitReader, partition: PartitionId, kind: PoisonKind) {
    reader
        .poison_tx
        .send(PoisonReport {
            partition,
            kind,
            reason: "gone".into(),
            overwrite: None,
        })
        .unwrap();
}

/// A unit whose descriptor names `members` objects, `data/object-0` onwards.
fn multi_member_unit(members: usize) -> Unit {
    let objects = (0..members)
        .map(|i| object(&format!("object-{i}"), 1, None))
        .collect();
    whole_unit("multi", objects)
}

/// A notification body naming each `(key, size)` under `data/`, pinned
/// to an ETag and carrying `re_enqueues`.
fn pinned_notification(objects: &[(&str, u64)], re_enqueues: u32) -> Vec<u8> {
    let records: Vec<serde_json::Value> = objects
        .iter()
        .map(|(key, size)| {
            serde_json::json!({
                "eventName": "ObjectCreated:Put",
                "spateReEnqueues": re_enqueues,
                "s3": {
                    "bucket": { "name": "bucket" },
                    "object": { "key": format!("data/{key}"), "size": size, "eTag": "old" },
                },
            })
        })
        .collect();
    serde_json::to_vec(&serde_json::json!({ "Records": records })).unwrap()
}

/// The report of the lane on `partition` that `data/<key>` was overwritten
/// to `size` bytes.
fn overwrite_report(partition: PartitionId, key: &str, size: u64) -> PoisonReport {
    PoisonReport {
        partition,
        kind: PoisonKind::EtagDrift,
        reason: "overwritten".into(),
        overwrite: Some(Box::new(Overwrite {
            key: format!("data/{key}"),
            etag: Some("\"new\"".into()),
            size,
            last_modified_ms: 1_000,
        })),
    }
}

/// Send `reader` an [`overwrite_report`].
fn report_overwrite(reader: &UnitReader, partition: PartitionId, key: &str, size: u64) {
    reader
        .poison_tx
        .send(overwrite_report(partition, key, size))
        .unwrap();
}

/// Deliver a pinned notification for `objects` at `re_enqueues`, start
/// `reader`, and return the receipt and the lanes it opens.
fn open_notification(
    reader: &mut UnitReader,
    script: &FeedScript,
    objects: &[(&str, u64)],
    re_enqueues: u32,
) -> (Receipt, Vec<PartitionId>) {
    let receipt = script.deliver(Unit::new("n", pinned_notification(objects, re_enqueues)));
    start(reader);
    (receipt, partitions(&lanes_added(poll(reader))))
}
