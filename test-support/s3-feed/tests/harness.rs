//! The harness over a scripted feed: what a worker records and writes, how
//! it stops, and the stalled check on a real bounded job.

use futures_util::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use spate_core::clock::tokio::{Clock as _, TestClock};
use spate_core::config::{FeedSection, PipelineConfig};
use spate_core::feed::memory::MemoryFeed;
use spate_core::feed::{Depth, DepthOf, Feed, FeedError, FeedErrorKind, Unit, wake_channel};
use spate_core::pipeline::{ExitReport, ExitState};
use spate_json::JsonFormat;
use spate_object_store::SplitDescriptor;
use spate_object_store::s3::S3Source;
use spate_test::{FeedScript, HANG, ScriptedFeed, WriteOutcome, scripted_feed, wait_until};
use spate_test_s3_feed::{
    CHECKPOINT, CLOSE_ON_TEST_CLOCK, DRAIN_TIMEOUT, PipelineConfigFeed, RecordingFeed, STEP,
    TWO_RANGES, Worker, assert_stalled, data_dir, file_source, launch_customized, launch_framed,
    pipeline_yaml, publish, recs, sorted, stage, stage_with_etag, two_range_unit, written,
};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

const SCRIPTED: &str = "feed:\n  scripted: {}\n";

/// A worker over the files under `data` reading from `feed`.
fn launch(data: &Path, feed: ScriptedFeed, extra: &str) -> Worker<ScriptedFeed> {
    launch_customized(
        move |_, _| Ok(feed),
        &file_source(data, extra),
        SCRIPTED,
        |_| {},
        |source| source,
        CHECKPOINT,
        None,
    )
}

fn acknowledged(script: &FeedScript, n: usize) {
    wait_until(HANG, &format!("{n} units acknowledged"), || {
        script.acknowledged().len() == n
    });
}

#[test]
fn the_recording_passes_each_call_on_and_records_it() {
    let (feed, script) = scripted_feed();
    let recording = RecordingFeed::new(Arc::new(feed));
    assert_eq!(recording.component_type(), "scripted");
    let first = script.deliver(Unit::new("a", b"a".to_vec()));
    assert_eq!(recording.receive(8).unwrap().len(), 1);
    let second = script.redeliver(first);
    assert_eq!(recording.receive(8).unwrap().len(), 1);
    assert_eq!(recording.deliveries(), [1, 2]);
    assert_eq!(recording.receipts(), [first, second]);

    recording.renew(second).unwrap();
    assert_eq!(script.renewed(), [second]);
    assert_eq!(
        recording.renew(first).unwrap_err().kind(),
        FeedErrorKind::Gone
    );

    recording.read_depth(DepthOf::Feed);
    recording.read_depth(DepthOf::DeadLetters);
    assert_eq!(recording.read_depth_calls(), 1);
    assert_eq!(script.read_depth_calls(DepthOf::DeadLetters), 1);

    assert!(format!("{recording:?}").starts_with("RecordingFeed {"));
    assert_eq!(recording.stop_receiving_calls(), 0);
    assert!(!recording.hands_back());
    script.hand_back_on_stop();
    assert!(recording.hands_back());
    recording.stop_receiving();
    assert_eq!(recording.stop_receiving_calls(), 1);
    assert_eq!(script.stop_receiving_calls(), 1);
    recording.hand_back(second).unwrap();
    assert_eq!(recording.handed_back(), [second]);
    assert_eq!(script.handed_back(), [second]);
    recording.close(Duration::from_secs(3));
    assert_eq!(recording.closes(), [Duration::from_secs(3)]);
    assert_eq!(script.closes(), [Duration::from_secs(3)]);

    // The feed gets the set time, and the record keeps the runtime's.
    let recording = recording.with_close_within(Duration::from_secs(9));
    recording.close(Duration::from_secs(4));
    assert_eq!(recording.closes(), [3, 4].map(Duration::from_secs));
    assert_eq!(script.closes(), [3, 9].map(Duration::from_secs));
}

/// The waker reaches the feed, which signals it for a unit already queued.
#[test]
fn the_recording_passes_the_section_check_on() {
    let recording = RecordingFeed::new(Arc::new(MemoryFeed::new()));
    let section: FeedSection =
        serde_yaml::from_str("memory: {}\nlocation: s3://ops/jobs/1/").expect("section");
    let err = recording.check_section(&section).unwrap_err().to_string();
    assert!(err.contains("`feed.location`"), "{err}");
}

#[test]
fn the_recording_passes_the_waker_on() {
    let (feed, script) = scripted_feed();
    let recording = RecordingFeed::new(Arc::new(feed));
    script.deliver(Unit::new("a", b"a".to_vec()));
    let (waker, park) = wake_channel();
    recording.set_waker(waker);
    assert!(park.park(Duration::ZERO));
}

#[test]
fn the_recording_passes_acknowledge_fail_and_publish_on() {
    let (feed, script) = scripted_feed();
    let recording = RecordingFeed::new(Arc::new(feed));
    let done = script.deliver(Unit::new("done", b"d".to_vec()));
    let bad = script.deliver(Unit::new("bad", b"b".to_vec()));
    recording.receive(8).unwrap();
    recording.acknowledge(done).unwrap();
    recording.fail(bad, "unreadable").unwrap();
    assert_eq!(script.acknowledged(), [done]);
    assert_eq!(script.failed(), [(bad, "unreadable".to_owned())]);
    publish(&recording, Unit::new("new", b"n".to_vec()));
    assert_eq!(script.published()[0].id, "new");
    assert!(Arc::ptr_eq(
        recording.inner(),
        &recording.clone().inner().clone()
    ));
}

/// `publish` returns once the feed has settled the unit, not before.
#[test]
fn publish_waits_for_the_confirmation() {
    let (feed, script) = scripted_feed();
    script.hold_publishes();
    std::thread::scope(|scope| {
        let publishing = scope.spawn(|| publish(&feed, Unit::new("held", b"h".to_vec())));
        wait_until(HANG, "the publish reaches the feed", || {
            script.published().len() == 1
        });
        script.release_publishes();
        publishing.join().expect("the publish settles");
    });
}

/// The `checkpoint` a test gives reaches the pipeline: a drain timeout
/// inside the stop reserve of a feed that hands back is refused at startup.
#[test]
fn the_checkpoint_section_reaches_the_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    let worker = launch_customized(
        move |_, _| Ok(feed),
        &file_source(&data, ""),
        SCRIPTED,
        |_| {},
        |source| source,
        "{ interval: 100ms, drain_timeout: 5s }",
        None,
    );
    let message = worker
        .run
        .wait_exit(HANG)
        .expect("the run exits")
        .unwrap_err()
        .to_string();
    assert!(message.contains("checkpoint.drain_timeout"), "{message}");
}

/// Two deliveries of one unit are read end to end: each row written, each
/// delivery acknowledged and recorded with its count.
#[test]
fn a_worker_reads_each_delivery_and_records_it() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("a", 2);
    let unit = stage(&data, "a.ndjson", &rows);
    let (feed, script) = scripted_feed();
    let first = script.deliver(unit.clone());
    let worker = launch(&data, feed, "");
    acknowledged(&script, 1);
    let second = script.deliver(unit);
    acknowledged(&script, 2);

    assert_eq!(worker.recording.deliveries(), [1, 2]);
    assert_eq!(worker.recording.receipts(), [first, second]);
    assert_eq!(
        written(&worker.script),
        sorted(rows.iter().chain(&rows).cloned().collect())
    );
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// The stop triggers the shutdown, and the feed sees one stop and one close.
#[test]
fn stop_ends_the_run_and_the_feed_sees_it() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    script.deliver(stage(&data, "a.ndjson", &recs("a", 1)));
    let worker = launch(&data, feed, "");
    acknowledged(&script, 1);
    assert_eq!(worker.stop(), ExitState::Completed);
    assert_eq!(worker.recording.stop_receiving_calls(), 1);
    assert_eq!(worker.recording.closes().len(), 1);
}

/// A stop on a test clock gives the feed's close [`CLOSE_ON_TEST_CLOCK`], and
/// the record keeps what the runtime gave.
#[test]
fn a_stop_on_a_test_clock_gives_the_close_longer() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    let worker = launch_customized(
        move |_, _| Ok(feed),
        &file_source(&data, ""),
        SCRIPTED,
        |_| {},
        |source| source,
        CHECKPOINT,
        Some(spate_core::clock::TestClock::frozen()),
    );
    assert_eq!(worker.stop(), ExitState::Completed);
    assert_eq!(script.closes(), [CLOSE_ON_TEST_CLOCK]);
    assert_eq!(worker.recording.closes(), [DRAIN_TIMEOUT]);
}

/// A stop on a test clock runs the sink's drain on the worker's `sink_clock`,
/// which nothing moves.
#[test]
fn a_stop_on_a_test_clock_drains_the_sink_on_a_frozen_clock() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.deliver(stage(&data, "a.ndjson", &recs("a", 1)));
    let worker = launch_customized(
        move |_, _| Ok(feed),
        &file_source(&data, ""),
        SCRIPTED,
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
        |source| source,
        CHECKPOINT,
        Some(spate_core::clock::TestClock::frozen()),
    );
    wait_until(HANG, "the write is held", || {
        worker.script.held_writes() == 1
    });
    let clock = Arc::clone(worker.sink_clock.as_ref().unwrap());
    let ends = clock.now() + DRAIN_TIMEOUT;
    worker.shutdown.trigger();
    wait_until(
        HANG,
        "the drain arms its deadline on the sink clock",
        || clock.has_slept_until(ends),
    );
    worker.script.release_writes();
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// `pre` scripts the sink before data flows, and `customize` is applied to
/// the source.
#[test]
fn pre_and_customize_reach_the_worker() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.deliver(stage(&data, "held.ndjson", &recs("h", 1)));
    let worker = launch_customized(
        move |_, _| Ok(feed),
        &file_source(&data, ""),
        SCRIPTED,
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
        |source| source,
        CHECKPOINT,
        None,
    );
    wait_until(HANG, "the first write is held", || {
        worker.script.held_writes() == 1
    });
    worker.script.release_writes();
    acknowledged(&script, 1);
    worker.stop();

    // A framer whose longest line is shorter than every record fails the unit.
    let (feed, script) = scripted_feed();
    let bad = script.deliver(stage(&data, "long.ndjson", &recs("l", 1)));
    let worker = launch_framed(
        move |_, _| Ok(feed),
        &file_source(&data, ""),
        SCRIPTED,
        |_| {},
        JsonFormat::default().framer_factory(16),
        |source| source,
        CHECKPOINT,
        None,
    );
    wait_until(HANG, "the unit fails", || {
        script.failed().iter().any(|(r, _)| *r == bad)
    });
    assert!(written(&worker.script).is_empty());
    worker.stop();
}

/// A unit staged with its ETag is read in full under [`TWO_RANGES`].
#[test]
fn a_two_range_unit_is_read_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (unit, rows) = two_range_unit(&data, "big");
    let descriptor = SplitDescriptor::decode(&unit.body).unwrap();
    assert!(descriptor.objects[0].etag.is_some());
    assert_eq!(rows.len(), 68);
    // Each line is 16,386 bytes with its newline, so the object fills one
    // 1 MiB range and part of a second.
    assert_eq!(descriptor.objects[0].size, 68 * 16_386);
    let (feed, script) = scripted_feed();
    script.deliver(unit);
    let worker = launch(&data, feed, TWO_RANGES);
    acknowledged(&script, 1);
    assert_eq!(written(&worker.script), sorted(rows));
    worker.stop();
}

#[test]
fn stage_with_etag_records_the_store_s_etag() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let plain = stage(&data, "a.ndjson", &recs("a", 1));
    let tagged = stage_with_etag(&data, "a.ndjson", &recs("a", 1));
    let plain = SplitDescriptor::decode(&plain.body).unwrap();
    let tagged = SplitDescriptor::decode(&tagged.body).unwrap();
    assert_eq!(plain.objects[0].etag, None);
    assert_eq!(tagged.objects[0].key, plain.objects[0].key);
    assert_eq!(tagged.objects[0].size, plain.objects[0].size);
    assert!(tagged.objects[0].etag.is_some());
}

#[test]
fn the_pipeline_file_carries_each_section() {
    let yaml = pipeline_yaml(
        &file_source(Path::new("/d"), "    x: 1\n"),
        SCRIPTED,
        "{ interval: 7s }",
    );
    let config = PipelineConfig::from_str(&yaml).unwrap();
    assert_eq!(config.pipeline.name, "feed-worker");
    assert!(yaml.contains("checkpoint: { interval: 7s }"), "{yaml}");
    assert!(
        yaml.contains("  s3:\n    url: \"file:///d/\"\n    x: 1\n"),
        "{yaml}"
    );
    assert!(config.feed.is_some());
    let feed: PipelineConfigFeed = serde_yaml::from_str(SCRIPTED).unwrap();
    assert_eq!(feed.feed.backend().component_type(), "scripted");
}

// ------------------------------------------------------------ stalled --

/// Run the job's lister once over `data`: it writes the job's fingerprint
/// and end marker at the location `section` names.
fn list_once(data: &Path, section: &str) {
    let config =
        PipelineConfig::from_str(&pipeline_yaml(&file_source(data, ""), section, CHECKPOINT))
            .unwrap();
    let rt = spate_test_support::one_worker_runtime();
    let (lister, _) = scripted_feed();
    S3Source::from_component_config(
        &config.source,
        rt.handle(),
        JsonFormat::default().framer_factory(1 << 20),
    )
    .unwrap()
    .list_once(config.feed.as_ref().unwrap(), Arc::new(lister))
    .unwrap();
}

/// A bounded job whose one unit is on the dead-letter destination, run until
/// it ends.
fn stalled_report() -> ExitReport {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let jobs = dir.path().join("jobs");
    let section = format!("{SCRIPTED}  location: \"file://{}/\"\n", jobs.display());

    list_once(&data, &section);

    let (feed, script) = scripted_feed();
    let poison = script.deliver(Unit::new("poison", b"x".to_vec()));
    script.dead_letter(poison);
    let clock = TestClock::frozen();
    let worker = {
        let clock = Arc::clone(&clock);
        launch_customized(
            move |_, _| Ok(feed),
            &file_source(&data, ""),
            &section,
            |_| {},
            move |source| source.with_io_clock(clock),
            CHECKPOINT,
            None,
        )
    };
    let mut exit = None;
    for _ in 0..100 {
        exit = worker.step_to_read(&clock);
        if exit.is_some() {
            break;
        }
    }
    exit.expect("the job ends")
}

#[test]
fn a_stalled_job_passes_the_stalled_check() {
    assert_stalled(
        &stalled_report(),
        &["the scripted dead-letter destination", "1 visible"],
    );
}

#[test]
#[should_panic(expected = "no \"2 visible\" in")]
fn the_stalled_check_wants_every_needle() {
    assert_stalled(&stalled_report(), &["1 visible", "2 visible"]);
}

/// A failed run whose reason is not a stall fails the check, whatever the
/// needles.
#[test]
#[should_panic(expected = "refused by the feed script")]
fn the_stalled_check_wants_a_stall() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, script) = scripted_feed();
    script.refuse_next_receive(FeedErrorKind::Fatal);
    let worker = launch(&data, feed, "");
    let report = worker
        .run
        .wait_exit(HANG)
        .expect("the run exits")
        .expect("the run starts");
    assert_eq!(report.exit_code(), 1);
    assert_stalled(&report, &[]);
}

/// A run that completes fails the check on its exit code.
#[test]
#[should_panic(expected = "right: 1")]
fn the_stalled_check_wants_a_failed_exit() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (feed, _script) = scripted_feed();
    let worker = launch(&data, feed, "");
    assert!(format!("{worker:?}").starts_with("Worker {"));
    worker.shutdown.trigger();
    let report = worker
        .run
        .wait_exit(HANG)
        .expect("the run exits")
        .expect("the run starts");
    assert_stalled(&report, &[]);
}

// ------------------------------------------------------- step_to_read --

/// The local file system, leaving each read of an end marker unanswered
/// while `hold` is set.
#[derive(Debug, Default)]
struct HeldMarker {
    files: LocalFileSystem,
    hold: AtomicBool,
    held: AtomicUsize,
}

impl std::fmt::Display for HeldMarker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HeldMarker({})", self.files)
    }
}

#[async_trait::async_trait]
impl ObjectStore for HeldMarker {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.files.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.files.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if location.filename() == Some("end") && self.hold.load(Ordering::SeqCst) {
            self.held.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        self.files.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        self.files.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.files.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.files.copy_opts(from, to, options).await
    }
}

/// Pins that a step reaches the next depth read when a delivery restarts the
/// end check during its read of the end marker. The check then reads again
/// one step after the read it dropped, where a single step never gets.
#[test]
fn a_step_passes_an_end_check_restarted_during_its_marker_read() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let jobs = dir.path().join("jobs");
    let section = format!("{SCRIPTED}  location: \"file://{}/\"\n", jobs.display());
    list_once(&data, &section);

    let (feed, script) = scripted_feed();
    // The startup probe and the check's first read find a peer's unit, so
    // the check's next step reads the marker again.
    let mut peer_held = Depth::new("the scripted feed", true);
    peer_held.in_flight = 1;
    for _ in 0..2 {
        script.answer_depth(DepthOf::Feed, Ok(peer_held.clone()));
    }
    let store = Arc::new(HeldMarker::default());
    let clock = TestClock::frozen();
    let worker = {
        let (store, clock) = (Arc::clone(&store), Arc::clone(&clock));
        launch_customized(
            move |_, _| Ok(feed),
            &file_source(&data, ""),
            &section,
            |_| {},
            move |source| source.with_location_store(store).with_io_clock(clock),
            CHECKPOINT,
            None,
        )
    };
    wait_until(HANG, "the check's first depth read", || {
        worker.recording.read_depth_calls() == 2
    });
    store.hold.store(true, Ordering::SeqCst);
    let from = clock.now();
    let exit = std::thread::scope(|scope| {
        let step = scope.spawn(|| worker.step_to_read(&clock));
        wait_until(HANG, "the check reads the end marker", || {
            store.held.load(Ordering::SeqCst) == 1
        });
        store.hold.store(false, Ordering::SeqCst);
        script.deliver(stage(&data, "late.ndjson", &recs("late", 1)));
        step.join().expect("the step ends")
    });
    assert!(exit.is_none(), "the job ended");
    assert_eq!(worker.recording.deliveries(), [1]);
    assert_eq!(worker.recording.read_depth_calls(), 3);
    assert_eq!(clock.now() - from, 2 * STEP, "one step, and one delivery's");
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that a step reaches the end of a job after reads of the dead-letter
/// depth that failed. The end check reads that depth again one step later, and
/// reads the feed no more, so the wait has no other sign to move the clock on.
#[test]
fn a_step_passes_dead_letter_reads_that_failed() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let jobs = dir.path().join("jobs");
    let section = format!("{SCRIPTED}  location: \"file://{}/\"\n", jobs.display());
    list_once(&data, &section);

    let (feed, script) = scripted_feed();
    let failed = || FeedError::new(FeedErrorKind::Retryable, "not yet");
    // More than one in a row: a step's own move of the clock passes one.
    for _ in 0..4 {
        script.answer_depth(DepthOf::DeadLetters, Err(failed()));
    }
    let clock = TestClock::frozen();
    let worker = {
        let clock = Arc::clone(&clock);
        launch_customized(
            move |_, _| Ok(feed),
            &file_source(&data, ""),
            &section,
            |_| {},
            move |source| source.with_io_clock(clock),
            CHECKPOINT,
            None,
        )
    };
    let report = (0..100).find_map(|_| worker.step_to_read(&clock));
    assert_eq!(report.expect("the job ends").state, ExitState::Completed);
    assert_eq!(script.read_depth_calls(DepthOf::DeadLetters), 5);
}
