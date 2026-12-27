//! A bounded feed job's location: a worker compares the lister's job
//! fingerprint before it receives a unit, and the one-pass lister writes the
//! fingerprint, deletes an earlier end marker, publishes the listing and
//! writes the end marker. A solo run on the in-process feed runs the lister
//! itself. Every timed rule runs on a test clock the test advances.

mod support;

use spate_core::checkpoint::Checkpointer;
use spate_core::clock::TestClock;
use spate_core::clock::tokio::{Clock, SharedClock, Sleep, TestClock as IoTestClock};
use spate_core::config::{ConfigError, FeedSection, PipelineConfig};
use spate_core::feed::memory::MemoryFeed;
use spate_core::feed::{Confirmation, Delivery, Feed, FeedError, FeedWaker, Receipt, Unit};
use spate_core::pipeline::ExitState;
use spate_core::source::{Source, SourceCtx, SourceEvent};
use spate_object_store::SplitDescriptor;
use spate_object_store::s3::{S3Source, split_id_for, split_id_for_range};
use spate_test::{ScriptedFeed, WriteOutcome, scripted_feed, wait_until};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::location::{OnCreate, location_store};
use support::spy::{SpyOptions, spying_local_store};
use support::{
    FINGERPRINT_KEY, HANG, LOCATION, Launched, PipelineYaml, captured_rows, data_dir, exit,
    failure_reason, fingerprint, launch, launch_customized, launch_customized_on_clock,
    launch_with_feed, launch_with_feed_on_clock, line_framer, lines_bytes, recs, running, sorted,
    stage_two_ranges, stop, test_options, unit_over, wait_for_gets,
};

const WINDOW: Duration = Duration::from_secs(5 * 60);
const POLL: Duration = Duration::from_secs(5);
const CHECKPOINT_KEY: &str = "jobs/backfill-1/checkpoint";

/// A worker over `data` on a scripted feed whose section names `location`,
/// with the location store and clock injected.
fn launch_worker(
    data: &Path,
    feed: ScriptedFeed,
    location: Option<&str>,
    store: Option<Arc<dyn object_store::ObjectStore>>,
    clock: Option<Arc<IoTestClock>>,
) -> Launched {
    launch_worker_on(data, feed, location, store, clock, None)
}

/// [`launch_worker`] with the runtime's stop timed on `stop_clock` when
/// given.
fn launch_worker_on(
    data: &Path,
    feed: ScriptedFeed,
    location: Option<&str>,
    store: Option<Arc<dyn object_store::ObjectStore>>,
    clock: Option<Arc<IoTestClock>>,
    stop_clock: Option<Arc<TestClock>>,
) -> Launched {
    let mut section = "feed:\n  scripted: {}\n".to_owned();
    if let Some(location) = location {
        section.push_str(&format!("  location: {location}\n"));
    }
    let yaml = PipelineYaml::file("s3-job-location", data)
        .section(&section)
        .build();
    let make_source = move |mut source: S3Source, _io| {
        if let Some(store) = store {
            source = source.with_location_store(store);
        }
        if let Some(clock) = clock {
            source = source.with_io_clock(clock);
        }
        source
    };
    let feed = Arc::new(feed);
    match stop_clock {
        Some(stop_clock) => {
            launch_with_feed_on_clock(&yaml, test_options(), |_| {}, feed, stop_clock, make_source)
        }
        None => launch_with_feed(&yaml, test_options(), |_| {}, feed, make_source),
    }
}

/// Pins the end-to-end refusal through a pipeline file: a worker whose
/// fingerprint differs from the lister's in compression fails startup with
/// exit code 1, naming the location and both fingerprints, before it
/// receives a unit. The location is a `file://` prefix the source builds a
/// store for itself.
#[test]
fn a_worker_with_another_fingerprint_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let jobs = dir.path().join("jobs").join("a");
    fs::create_dir_all(&jobs).unwrap();
    let theirs = fingerprint(&data, "Zstd", "0a");
    fs::write(jobs.join("fingerprint"), &theirs).unwrap();
    let location = format!("file://{}/", jobs.display());
    let (feed, script) = scripted_feed();
    script.deliver(unit_over(&data, "a.ndjson"));

    let l = launch_worker(&data, feed, Some(&location), None, None);
    let report = exit(&l);
    assert_eq!(report.exit_code(), 1);
    let reason = failure_reason(&report);
    assert!(reason.contains(&location), "{reason}");
    assert!(reason.contains(&theirs), "{reason}");
    assert!(
        reason.contains(&fingerprint(&data, "Auto", "0a")),
        "{reason}"
    );
    assert!(script.delivered().is_empty(), "nothing was received");
}

/// Pins the window's boundary: one poll short of the window the worker is
/// still reading, and at the window it fails naming the location and the
/// window, having received nothing.
#[test]
fn a_worker_exits_when_no_fingerprint_appears_within_a_settling_window() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    let (feed, script) = scripted_feed();
    script.deliver(unit_over(&data, "a.ndjson"));
    let clock = IoTestClock::frozen();

    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    let mut reads = 1;
    clock.advance_stepped(WINDOW - POLL, POLL, || {
        reads += 1;
        wait_for_gets(&hooks, reads);
    });
    assert!(running(&l), "still waiting");
    clock.advance(POLL);
    let report = exit(&l);
    let reason = failure_reason(&report);
    assert!(
        reason.contains(LOCATION) && reason.contains("300s"),
        "{reason}"
    );
    assert_eq!(hooks.get_calls(), reads, "no read at the window itself");
    assert!(script.delivered().is_empty(), "nothing was received");
}

/// Pins that a fingerprint the lister writes inside the window lets the
/// worker start and read its units.
#[test]
fn a_fingerprint_written_within_the_window_lets_the_worker_start() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    let (feed, script) = scripted_feed();
    let receipt = script.deliver(unit_over(&data, "a.ndjson"));
    let clock = IoTestClock::frozen();

    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    clock.advance(POLL);
    wait_for_gets(&hooks, 2);
    hooks.seed(FINGERPRINT_KEY, fingerprint(&data, "Auto", "0a").as_bytes());
    clock.advance(POLL);
    wait_until(HANG, "the unit is acknowledged", || {
        script.acknowledged() == vec![receipt]
    });
    stop(&l);
}

/// Pins that a fingerprint read the store never answers is abandoned at the
/// window.
#[test]
fn a_fingerprint_read_that_never_answers_ends_at_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.hang_gets();
    let (feed, _script) = scripted_feed();
    let clock = IoTestClock::frozen();

    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    clock.advance(WINDOW);
    let reason = failure_reason(&exit(&l));
    assert!(
        reason.contains("answered no read") && reason.contains("300s"),
        "{reason}"
    );
}

/// Pins that a retryable read error is retried at the next poll.
#[test]
fn a_transient_location_error_is_retried_within_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    hooks.seed(FINGERPRINT_KEY, fingerprint(&data, "Auto", "0a").as_bytes());
    hooks.fail_next_gets(1);
    let (feed, script) = scripted_feed();
    let receipt = script.deliver(unit_over(&data, "a.ndjson"));
    let clock = IoTestClock::frozen();

    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    clock.advance(POLL);
    wait_until(HANG, "the unit is acknowledged", || {
        script.acknowledged() == vec![receipt]
    });
    stop(&l);
}

/// Pins that a stop during the wait ends the run at the next poll, before
/// the window and with nothing received, on a feed that hands back as on
/// one that does not: holding nothing, the stop reads nothing on.
#[test]
fn a_stop_during_the_fingerprint_wait_ends_the_run() {
    for hands_back in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let data = data_dir(&dir);
        let (store, hooks) = location_store();
        let (feed, script) = scripted_feed();
        if hands_back {
            script.hand_back_on_stop();
        }
        script.deliver(unit_over(&data, "a.ndjson"));
        let clock = IoTestClock::frozen();

        let l = launch_worker_on(
            &data,
            feed,
            Some(LOCATION),
            Some(store),
            Some(Arc::clone(&clock)),
            Some(TestClock::frozen()),
        );
        wait_for_gets(&hooks, 1);
        l.shutdown.trigger();
        clock.advance(POLL);
        let report = exit(&l);
        assert_eq!(report.state, ExitState::Completed);
        assert!(script.delivered().is_empty(), "nothing was received");
        assert_eq!(script.stop_receiving_calls(), usize::from(hands_back));
        assert!(script.handed_back().is_empty());
    }
}

/// Pins that a worker's own `compression` enters the fingerprint it
/// compares: one set to `none` refuses a job fingerprinted with `auto`.
#[test]
fn a_worker_with_its_own_compression_refuses_the_listers_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let jobs = dir.path().join("jobs").join("a");
    fs::create_dir_all(&jobs).unwrap();
    fs::write(jobs.join("fingerprint"), fingerprint(&data, "Auto", "0a")).unwrap();
    let location = format!("file://{}/", jobs.display());
    let (feed, script) = scripted_feed();
    script.deliver(unit_over(&data, "a.ndjson"));
    let yaml = PipelineYaml::file("s3-job-location-compression", &data)
        .source("compression", "none")
        .section(&format!(
            "feed:\n  scripted: {{}}\n  location: {location}\n"
        ))
        .build();
    let l = launch_with_feed(&yaml, test_options(), |_| {}, Arc::new(feed), |s, _| s);
    let reason = failure_reason(&exit(&l));
    assert!(reason.contains("compression=None"), "{reason}");
    assert!(script.delivered().is_empty(), "nothing was received");
}

/// Pins that `configure_feed` refuses a location under the source's prefix
/// as a `feed` component error naming the key.
#[test]
fn configure_feed_refuses_a_location_under_the_source_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rt = runtime();
    let mut source = lister_source(&data, &rt, "");
    let (feed, _script) = scripted_feed();
    let err = source
        .configure_feed(
            &section(
                "scripted",
                Some(&format!("file://{}/jobs/a/", data.display())),
            ),
            Arc::new(feed),
            spate_core::feed::FeedOrigin::Section,
        )
        .expect_err("a location under the source prefix is refused");
    assert!(
        matches!(&err, ConfigError::Component { context, .. } if context == "feed"),
        "{err:?}"
    );
    assert!(err.to_string().contains("outside the prefix"), "{err}");
}

/// Pins that the fingerprint reads keep a fixed schedule from the wait's
/// start: after reads at 0 s and a late 7 s, the third falls at 10 s.
#[test]
fn a_late_wakeup_does_not_shift_the_next_fingerprint_read() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    let (feed, _script) = scripted_feed();
    let clock = IoTestClock::frozen();
    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    clock.advance(Duration::from_secs(7));
    wait_for_gets(&hooks, 2);
    clock.advance(Duration::from_secs(3));
    wait_for_gets(&hooks, 3);
    l.shutdown.trigger();
    clock.advance(POLL);
    assert_eq!(exit(&l).state, ExitState::Completed);
}

/// Pins that a shutdown ends the wait while a read is in flight that the
/// store never answers, at the next poll step and well before the window.
#[test]
fn a_stop_during_a_read_that_never_answers_ends_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.hang_gets();
    let (feed, script) = scripted_feed();
    script.deliver(unit_over(&data, "a.ndjson"));
    let clock = IoTestClock::frozen();
    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    l.shutdown.trigger();
    clock.advance(POLL);
    assert_eq!(exit(&l).state, ExitState::Completed);
    assert!(script.delivered().is_empty(), "nothing was received");
}

/// Pins that a read in flight is kept across poll steps: a store slower
/// than one step is not asked again while it has not answered.
#[test]
fn a_read_in_flight_is_kept_across_poll_steps() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.hang_gets();
    let (feed, _script) = scripted_feed();
    let clock = IoTestClock::frozen();
    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    clock.advance_stepped(3 * POLL, POLL, || {
        let next = clock.now() + POLL;
        wait_until(HANG, "the wait re-arms at the next step", || {
            clock.has_slept_until(next)
        });
    });
    assert_eq!(
        hooks.get_calls(),
        1,
        "the read in flight is not issued again"
    );
    l.shutdown.trigger();
    clock.advance(POLL);
    assert_eq!(exit(&l).state, ExitState::Completed);
}

/// A test clock that counts wakeups and notes any asked for at an instant
/// already reached.
#[derive(Debug)]
struct PastWakeups {
    inner: Arc<IoTestClock>,
    asked: AtomicBool,
    wakeups: AtomicUsize,
}

impl Clock for PastWakeups {
    fn now(&self) -> tokio::time::Instant {
        self.inner.now()
    }

    fn sleep_until(&self, deadline: tokio::time::Instant) -> Sleep {
        if deadline <= self.inner.now() {
            self.asked.store(true, Ordering::SeqCst);
        }
        self.wakeups.fetch_add(1, Ordering::SeqCst);
        self.inner.sleep_until(deadline)
    }
}

/// Pins that a read in flight is checked at each next poll step, never at
/// an instant already reached, which would spin while the store does not
/// answer: the wait re-arms past the first step, then ends on the stop.
#[test]
fn a_read_in_flight_is_checked_at_the_next_step_only() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.hang_gets();
    let (feed, _script) = scripted_feed();
    let test_clock = IoTestClock::frozen();
    let clock = Arc::new(PastWakeups {
        inner: Arc::clone(&test_clock),
        asked: AtomicBool::new(false),
        wakeups: AtomicUsize::new(0),
    });
    let yaml = PipelineYaml::file("s3-job-location-steps", &data)
        .section(&format!(
            "feed:\n  scripted: {{}}\n  location: {LOCATION}\n"
        ))
        .build();
    let l = {
        let clock = Arc::clone(&clock);
        launch_with_feed(
            &yaml,
            test_options(),
            |_| {},
            Arc::new(feed),
            move |s, _| {
                s.with_location_store(store)
                    .with_io_clock(clock as SharedClock)
            },
        )
    };
    wait_for_gets(&hooks, 1);
    test_clock.advance(POLL);
    wait_until(HANG, "the wait re-arms past the first step", || {
        clock.wakeups.load(Ordering::SeqCst) >= 2
    });
    l.shutdown.trigger();
    test_clock.advance(POLL);
    assert_eq!(exit(&l).state, ExitState::Completed);
    assert!(
        !clock.asked.load(Ordering::SeqCst),
        "the wait asked for a wakeup already reached"
    );
}

/// Pins that a wait whose every read fails retryably ends at the window
/// with the last read's error, logged at WARN as each read fails.
#[test]
#[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
fn a_location_failing_every_read_reports_the_last_error_at_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let yaml = PipelineYaml::file("s3-job-location-failing", &data).build();
    let config = PipelineConfig::from_str(&yaml).unwrap();
    let rt = runtime();
    let (store, hooks) = location_store();
    hooks.fail_next_gets(usize::MAX);
    let clock = IoTestClock::frozen();
    let mut source = S3Source::from_component_config(&config.source, rt.handle(), line_framer)
        .unwrap()
        .with_location_store(store)
        .with_io_clock(Arc::clone(&clock) as SharedClock);
    let (feed, _script) = scripted_feed();
    source
        .configure_feed(
            &section("scripted", Some(LOCATION)),
            Arc::new(feed),
            spate_core::feed::FeedOrigin::Section,
        )
        .unwrap();
    let stepper = {
        let hooks = hooks.clone();
        let clock = Arc::clone(&clock);
        std::thread::spawn(move || {
            let mut reads = 1;
            wait_for_gets(&hooks, reads);
            clock.advance_stepped(WINDOW, POLL, || {
                reads += 1;
                if reads <= 60 {
                    wait_for_gets(&hooks, reads);
                }
            });
        })
    };
    let mut err = None;
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        err = source
            .open(SourceCtx::new(Checkpointer::new().handle()))
            .err();
    });
    stepper.join().unwrap();
    let err = spate_core::error::chain(&err.expect("the wait fails at the window"));
    assert!(
        err.contains("no read succeeded") && err.contains("connection reset"),
        "{err}"
    );
    assert!(
        err.contains("the last failed: source error (Retryable): "),
        "{err}"
    );
    let warned: Vec<_> = lines
        .iter()
        .filter(|l| l.contains("reading the job fingerprint failed"))
        .collect();
    assert!(warned.len() >= 2, "one WARN per failed read: {lines:#?}");
    assert!(
        warned.iter().all(|l| l.contains("connection reset")),
        "each WARN carries the store's error: {warned:#?}"
    );
}

/// Pins that a read in flight at the window, after an earlier read failed,
/// ends the wait naming that failure.
#[test]
fn an_unanswered_read_after_a_failed_one_names_the_failure() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.fail_next_gets(1);
    let (feed, _script) = scripted_feed();
    let clock = IoTestClock::frozen();
    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    hooks.hang_gets();
    clock.advance(POLL);
    wait_for_gets(&hooks, 2);
    clock.advance(WINDOW);
    let reason = failure_reason(&exit(&l));
    assert!(reason.contains("connection reset"), "{reason}");
}

/// Pins that a read finding nothing clears an earlier read's failure, so a
/// wait whose last reads found no fingerprint reports "none appeared".
#[test]
fn a_read_finding_nothing_clears_an_earlier_failure() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.fail_next_gets(1);
    let (feed, _script) = scripted_feed();
    let clock = IoTestClock::frozen();
    let l = launch_worker(
        &data,
        feed,
        Some(LOCATION),
        Some(store),
        Some(Arc::clone(&clock)),
    );
    wait_for_gets(&hooks, 1);
    let mut reads = 1;
    clock.advance_stepped(WINDOW, POLL, || {
        reads += 1;
        if reads <= 60 {
            wait_for_gets(&hooks, reads);
        }
    });
    let reason = failure_reason(&exit(&l));
    assert!(reason.contains("none appeared"), "{reason}");
    assert!(!reason.contains("connection reset"), "{reason}");
}

/// Pins the INFO line naming the location and the window when the wait
/// starts, and that the source becomes ready once the fingerprint matches.
#[test]
#[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
fn the_fingerprint_wait_logs_the_location_and_window() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let yaml = PipelineYaml::file("s3-job-location-log", &data).build();
    let config = PipelineConfig::from_str(&yaml).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (store, hooks) = location_store();
    let clock = IoTestClock::frozen();
    let mut source = S3Source::from_component_config(&config.source, rt.handle(), line_framer)
        .unwrap()
        .with_location_store(store)
        .with_io_clock(Arc::clone(&clock) as SharedClock);
    let mut section = FeedSection::new(spate_test::component_config("scripted", "{}"));
    section.location = Some(LOCATION.to_owned());
    let (feed, _script) = scripted_feed();
    source
        .configure_feed(
            &section,
            Arc::new(feed),
            spate_core::feed::FeedOrigin::Section,
        )
        .unwrap();

    let writer = {
        let hooks = hooks.clone();
        let clock = Arc::clone(&clock);
        let fp = fingerprint(&data, "Auto", "0a");
        std::thread::spawn(move || {
            wait_for_gets(&hooks, 1);
            hooks.seed(FINGERPRINT_KEY, fp.as_bytes());
            clock.advance(POLL);
        })
    };
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        source
            .open(SourceCtx::new(Checkpointer::new().handle()))
            .unwrap();
    });
    writer.join().unwrap();
    assert!(
        lines
            .iter()
            .any(|l| l.contains("waiting for the job fingerprint")
                && l.contains(LOCATION)
                && l.contains("300s")),
        "{lines:#?}"
    );
    assert!(matches!(
        source.poll_events(Duration::from_millis(10)).unwrap(),
        SourceEvent::LanesAssigned(_)
    ));
}

/// Pins that a job whose `feed:` section names no location reads nothing
/// outside its data prefix and starts at once. This holds without the job
/// location; it guards the continuous path against the change.
#[test]
fn a_continuous_job_reads_no_marker_or_fingerprint() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, spy) = spying_local_store(SpyOptions::default());
    let (feed, script) = scripted_feed();
    let receipt = script.deliver(unit_over(&data, "a.ndjson"));
    let yaml = PipelineYaml::file("s3-continuous", &data)
        .section("feed:\n  scripted: {}\n")
        .build();
    let l = launch_with_feed(
        &yaml,
        test_options(),
        |_| {},
        Arc::new(feed),
        move |source, _io| source.with_store(store),
    );
    wait_until(HANG, "the unit is acknowledged", || {
        script.acknowledged() == vec![receipt]
    });
    stop(&l);
    let prefix = data.display().to_string();
    let prefix = prefix.trim_start_matches('/');
    for get in spy.gets() {
        assert!(
            get.key.starts_with(prefix),
            "read outside the data prefix: {}",
            get.key
        );
    }
    assert_eq!(spy.list_calls(), 0, "a worker never lists");
}

/// A source over `data` for a lister run, with `extra` source keys.
fn lister_source(data: &Path, rt: &tokio::runtime::Runtime, extra: &str) -> S3Source {
    let body = format!(
        "url: \"file://{}/\"\nsplit_target_bytes: 1MiB\n{extra}",
        data.display()
    );
    let section = spate_test::component_config("s3", &body);
    S3Source::from_component_config(&section, rt.handle(), line_framer).unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn section(backend: &str, location: Option<&str>) -> FeedSection {
    let mut section = FeedSection::new(spate_test::component_config(backend, "{}"));
    section.location = location.map(str::to_owned);
    section
}

/// A file location under `dir`, outside the data prefix.
fn file_location(dir: &tempfile::TempDir) -> (String, PathBuf) {
    let path = dir.path().join("jobs").join("a");
    (format!("file://{}/", path.display()), path)
}

/// A feed that notes, at its first publish, whether the location holds an
/// end marker and a fingerprint, then publishes to a scripted feed.
struct ObservingFeed {
    inner: ScriptedFeed,
    location: PathBuf,
    first: Mutex<Option<(bool, bool)>>,
}

impl Feed for ObservingFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }
    fn set_waker(&self, waker: FeedWaker) {
        self.inner.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.inner.receive(max)
    }
    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.inner.renew(receipt)
    }
    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.inner.acknowledge(receipt)
    }
    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        self.inner.fail(receipt, reason)
    }
    fn publish(&self, unit: Unit) -> Confirmation {
        self.first.lock().unwrap().get_or_insert_with(|| {
            (
                self.location
                    .join("end")
                    .try_exists()
                    .expect("stat the end marker"),
                self.location
                    .join("fingerprint")
                    .try_exists()
                    .expect("stat the fingerprint"),
            )
        });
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
        self.inner.hand_back(receipt)
    }
    fn close(&self, within: std::time::Duration) -> Option<Confirmation> {
        self.inner.close(within)
    }
}

/// Pins that a lister run deletes the end marker an earlier run left, and
/// writes its fingerprint, before its first publish, and logs the delete.
#[test]
fn a_lister_run_deletes_an_earlier_marker_before_its_first_publish() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (location, path) = file_location(&dir);
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("end"), b"run=earlier\n").unwrap();
    let rt = runtime();
    let (inner, script) = scripted_feed();
    let feed = Arc::new(ObservingFeed {
        inner,
        location: path.clone(),
        first: Mutex::new(None),
    });

    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        lister_source(&data, &rt, "")
            .list_once(
                &section("scripted", Some(&location)),
                Arc::clone(&feed) as Arc<dyn Feed>,
            )
            .unwrap();
    });
    assert_eq!(script.published().len(), 1);
    assert_eq!(
        *feed.first.lock().unwrap(),
        Some((false, true)),
        "at the first publish the marker is gone and the fingerprint is there"
    );
    assert!(
        lines
            .iter()
            .any(|l| l.contains("deleted the end marker") && l.contains(&location)),
        "{lines:#?}"
    );
}

/// Pins that a first lister run on a location that does not exist yet
/// creates its fingerprint and publishes, and over a `file://` source keeps
/// no checkpoint.
#[test]
fn a_first_lister_run_on_an_empty_file_location_starts() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (location, path) = file_location(&dir);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    assert_eq!(script.published().len(), 1);
    assert_eq!(
        fs::read_to_string(path.join("fingerprint")).unwrap(),
        fingerprint(&data, "Auto", "0a")
    );
    assert!(!path.join("checkpoint").try_exists().unwrap());
}

/// Pins that a lister over a store given to `with_store` under a `file://`
/// URL keeps no checkpoint, since that store's offset listing walks
/// unsorted.
#[test]
fn a_lister_over_an_injected_store_under_a_file_url_keeps_no_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (data_store, _) = spying_local_store(SpyOptions::default());
    let (location, path) = file_location(&dir);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .with_store(data_store)
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    assert_eq!(script.published().len(), 1);
    assert!(path.join("fingerprint").try_exists().unwrap());
    assert!(!path.join("checkpoint").try_exists().unwrap());
}

/// Pins that a lister finding another fingerprint, differing in the
/// delimiter, refuses before it publishes and leaves the location as it was.
#[test]
fn a_lister_with_another_fingerprint_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (location, path) = file_location(&dir);
    fs::create_dir_all(&path).unwrap();
    let theirs = fingerprint(&data, "Auto", "09");
    fs::write(path.join("fingerprint"), &theirs).unwrap();
    fs::write(path.join("end"), b"run=earlier\n").unwrap();
    fs::write(path.join("checkpoint"), b"earlier/key").unwrap();
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap_err()
        .to_string();
    assert!(err.contains(&theirs), "{err}");
    assert!(err.contains(&fingerprint(&data, "Auto", "0a")), "{err}");
    assert!(script.published().is_empty());
    assert_eq!(
        fs::read_to_string(path.join("fingerprint")).unwrap(),
        theirs
    );
    assert_eq!(fs::read(path.join("end")).unwrap(), b"run=earlier\n");
    assert_eq!(fs::read(path.join("checkpoint")).unwrap(), b"earlier/key");
}

/// Pins that a re-run whose compression changed refuses the earlier run's
/// location.
#[test]
fn a_rerun_with_a_changed_configuration_refuses_the_earlier_location() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (location, _) = file_location(&dir);
    let rt = runtime();
    let (feed, _) = scripted_feed();
    lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "compression: none\n")
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap_err()
        .to_string();
    assert!(err.contains("compression=None"), "{err}");
    assert!(script.published().is_empty());
}

/// Pins that a lister finding its own fingerprint publishes and leaves it
/// as it was.
#[test]
fn a_lister_finding_its_own_fingerprint_proceeds() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    let mine = fingerprint(&data, "Auto", "0a");
    hooks.seed(FINGERPRINT_KEY, mine.as_bytes());
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed))
        .unwrap();
    assert_eq!(script.published().len(), 1);
    assert_eq!(hooks.read(FINGERPRINT_KEY).unwrap(), mine.as_bytes());
}

/// Pins that the lister writes its fingerprint with a conditional create,
/// and on `AlreadyExists` compares the stored one and proceeds.
#[test]
fn a_lister_whose_fingerprint_write_reports_already_exists_compares_the_stored_one() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    hooks.on_next_create(OnCreate::StoreThenAlreadyExists);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed))
        .unwrap();
    assert_eq!(hooks.create_calls(), 1, "one conditional create");
    assert_eq!(script.published().len(), 1);
}

/// Pins that a fingerprint reported present but read as absent is created
/// again.
#[test]
fn a_lister_recreates_a_fingerprint_missing_after_already_exists() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    hooks.on_next_create(OnCreate::AlreadyExistsOnce);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed))
        .unwrap();
    assert_eq!(hooks.create_calls(), 2);
    assert_eq!(
        hooks.read(FINGERPRINT_KEY).unwrap(),
        fingerprint(&data, "Auto", "0a").as_bytes()
    );
    assert_eq!(script.published().len(), 1);
}

/// Pins that a store client with conditional put turned off fails the
/// lister, naming the setting.
#[test]
fn a_lister_whose_location_refuses_conditional_put_names_the_setting() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (store, hooks) = location_store();
    hooks.on_next_create(OnCreate::NotImplemented);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed))
        .unwrap_err()
        .to_string();
    assert!(err.contains("aws_conditional_put"), "{err}");
    assert!(script.published().is_empty());
}

/// Pins that a lister on a durable feed with no location refuses before it
/// sends any request.
#[test]
fn a_lister_on_a_durable_feed_without_a_location_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (data_store, spy) = spying_local_store(SpyOptions::default());
    let (store, hooks) = location_store();
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_store(data_store)
        .with_location_store(store)
        .list_once(&section("scripted", None), Arc::new(feed))
        .unwrap_err();
    assert_eq!(err.class(), spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("`feed.location`"), "{err}");
    assert!(err.reason().contains("`scripted`"), "{err}");
    assert!(script.published().is_empty());
    assert_eq!(spy.list_calls(), 0);
    assert!(spy.gets().is_empty());
    assert_eq!(hooks.request_calls(), 0);
}

/// A scripted feed that refuses every `feed:` section in `check_section`.
struct RefusingSectionFeed(ScriptedFeed);

const SECTION_REFUSAL: &str = "feed.scripted: `attempt_cap` does not apply to `scripted`";

impl Feed for RefusingSectionFeed {
    fn component_type(&self) -> &str {
        self.0.component_type()
    }
    fn check_section(&self, _section: &FeedSection) -> Result<(), ConfigError> {
        Err(ConfigError::Validation(SECTION_REFUSAL.into()))
    }
    fn set_waker(&self, waker: FeedWaker) {
        self.0.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.0.receive(max)
    }
    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.renew(receipt)
    }
    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.acknowledge(receipt)
    }
    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        self.0.fail(receipt, reason)
    }
    fn publish(&self, unit: Unit) -> Confirmation {
        self.0.publish(unit)
    }
}

/// Pins that a lister run hands the section to the feed's `check_section`
/// and fails with its refusal before it sends any request.
#[test]
fn a_lister_whose_feed_refuses_the_section_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (data_store, spy) = spying_local_store(SpyOptions::default());
    let (store, hooks) = location_store();
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_store(data_store)
        .with_location_store(store)
        .list_once(
            &section("scripted", Some(LOCATION)),
            Arc::new(RefusingSectionFeed(feed)),
        )
        .unwrap_err();
    assert_eq!(err.class(), spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains(SECTION_REFUSAL), "{err}");
    assert!(script.published().is_empty());
    assert_eq!(spy.list_calls(), 0);
    assert!(spy.gets().is_empty());
    assert_eq!(hooks.request_calls(), 0);
}

/// A lister source over `s3://data-bucket/data/`, reading `data` and keeping
/// its job location in `location`.
fn resuming_source(
    rt: &tokio::runtime::Runtime,
    data: &Arc<dyn object_store::ObjectStore>,
    location: &Arc<dyn object_store::ObjectStore>,
) -> S3Source {
    let section = PipelineYaml::s3("resuming", "s3://data-bucket/data/").source_section();
    S3Source::from_component_config(&section, rt.handle(), line_framer)
        .unwrap()
        .with_store(Arc::clone(data))
        .with_location_store(Arc::clone(location))
}

/// The keys every published unit names, in publish order.
fn published_keys(script: &spate_test::FeedScript) -> Vec<String> {
    script.published().iter().flat_map(unit_keys).collect()
}

/// Pins resume end to end through `list_once`: a second run lists only the
/// keys after the checkpoint the first left, and a run after the operator
/// deletes the checkpoint lists the whole prefix.
#[test]
fn a_lister_resumes_after_its_checkpoint() {
    use object_store::{ObjectStoreExt as _, PutPayload};
    let rt = runtime();
    let data: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let put = |key: &str| {
        rt.block_on(data.put(
            &object_store::path::Path::from(key),
            PutPayload::from_static(b"row\n"),
        ))
        .unwrap();
    };
    put("data/a");
    put("data/b");
    let (location, hooks) = location_store();
    let section = section("scripted", Some(LOCATION));

    let (feed, script) = scripted_feed();
    resuming_source(&rt, &data, &location)
        .list_once(&section, Arc::new(feed))
        .unwrap();
    assert_eq!(published_keys(&script), ["data/a", "data/b"]);
    assert_eq!(hooks.read(CHECKPOINT_KEY).unwrap(), b"data/b");

    put("data/c");
    put("data/d");
    let (feed, script) = scripted_feed();
    resuming_source(&rt, &data, &location)
        .list_once(&section, Arc::new(feed))
        .unwrap();
    assert_eq!(published_keys(&script), ["data/c", "data/d"]);
    assert_eq!(hooks.read(CHECKPOINT_KEY).unwrap(), b"data/d");

    rt.block_on(location.delete(&object_store::path::Path::from(CHECKPOINT_KEY)))
        .unwrap();
    let (feed, script) = scripted_feed();
    resuming_source(&rt, &data, &location)
        .list_once(&section, Arc::new(feed))
        .unwrap();
    assert_eq!(
        published_keys(&script),
        ["data/a", "data/b", "data/c", "data/d"]
    );
}

/// Pins resume at a `file://` location, whose store answers a delete of an
/// absent object `NotFound`: a first run over an injected data store lists
/// everything and leaves the checkpoint, and the next lists after it.
#[test]
fn a_lister_resumes_at_a_file_location() {
    use object_store::{ObjectStoreExt as _, PutPayload};
    let dir = tempfile::tempdir().unwrap();
    let (location, path) = file_location(&dir);
    let rt = runtime();
    let data: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let put = |key: &str| {
        rt.block_on(data.put(
            &object_store::path::Path::from(key),
            PutPayload::from_static(b"row\n"),
        ))
        .unwrap();
    };
    put("data/a");
    let source = || {
        let section = PipelineYaml::s3("resuming", "s3://data-bucket/data/").source_section();
        S3Source::from_component_config(&section, rt.handle(), line_framer)
            .unwrap()
            .with_store(Arc::clone(&data))
    };
    let (feed, script) = scripted_feed();
    source()
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    assert_eq!(published_keys(&script), ["data/a"]);
    assert_eq!(fs::read(path.join("checkpoint")).unwrap(), b"data/a");

    put("data/b");
    let (feed, script) = scripted_feed();
    source()
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    assert_eq!(published_keys(&script), ["data/b"]);
}

/// Pins that a lister on the in-process feed refuses a job location, which
/// that feed has no use for, before it sends any request.
#[test]
fn a_lister_on_the_memory_feed_with_a_location_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, hooks) = location_store();
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("memory", Some(LOCATION)), Arc::new(feed))
        .unwrap_err();
    assert_eq!(err.class(), spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("`feed.location`"), "{err}");
    assert!(script.published().is_empty());
    assert_eq!(hooks.request_calls(), 0);
}

/// Pins that a lister run given a feed other than the one its section names
/// refuses, naming both, before it sends any request.
#[test]
fn a_lister_given_a_feed_the_section_does_not_name_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (data_store, spy) = spying_local_store(SpyOptions::default());
    let (store, hooks) = location_store();
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_store(data_store)
        .with_location_store(store)
        .list_once(&section("sqs", Some(LOCATION)), Arc::new(feed))
        .unwrap_err();
    assert_eq!(err.class(), spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("names the `sqs` feed"), "{err}");
    assert!(err.reason().contains("given the `scripted` feed"), "{err}");
    assert!(script.published().is_empty());
    assert_eq!(spy.list_calls(), 0);
    assert_eq!(hooks.request_calls(), 0);
}

/// Pins the published units through `list_once`: each small object in
/// exactly one whole unit, which it shares when the large object does not
/// list between them, and ranges tiling the large one, with the ids the
/// public derivations mint, and nothing from the location.
#[test]
fn a_lister_run_publishes_small_objects_together_and_ranges_alone() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    fs::write(data.join("b.ndjson"), lines_bytes(&recs("b", 7))).unwrap();
    let big: Vec<String> = (0..40_000)
        .map(|i| format!("{{\"row\":{i:08},\"pad\":\"{}\"}}", "x".repeat(48)))
        .collect();
    fs::write(data.join("big.ndjson"), lines_bytes(&big)).unwrap();
    let big_size = fs::metadata(data.join("big.ndjson")).unwrap().len();
    assert!(
        big_size > 2 << 20,
        "the big object spans several 1 MiB ranges"
    );
    let (location, _) = file_location(&dir);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();

    let mut whole: BTreeMap<String, usize> = BTreeMap::new();
    let mut next = 0;
    for unit in script.published() {
        let descriptor = SplitDescriptor::decode(&unit.body).unwrap();
        if let Some(range) = descriptor.range {
            let object = &descriptor.objects[0];
            assert!(object.key.ends_with("big.ndjson"));
            assert_eq!(range.start, next);
            let want =
                split_id_for_range(&object.key, object.etag.as_deref().unwrap(), range).unwrap();
            assert_eq!(unit.id, want);
            next = range.end;
            continue;
        }
        let want = split_id_for(
            descriptor
                .objects
                .iter()
                .map(|o| (o.key.as_str(), o.etag.as_deref())),
        )
        .unwrap();
        assert_eq!(unit.id, want, "a whole unit's id is its member set's");
        for object in &descriptor.objects {
            *whole.entry(object.key.clone()).or_default() += 1;
        }
    }
    assert_eq!(next, big_size, "the ranges tile the large object");
    let names: Vec<(&str, usize)> = whole
        .iter()
        .map(|(k, n)| (k.rsplit('/').next().unwrap(), *n))
        .collect();
    assert_eq!(names, [("a.ndjson", 1), ("b.ndjson", 1)]);
}

/// Pins each store's answer to a second conditional create of one key, the
/// answer the lister's read-first fingerprint check rests on. Garage stores
/// the second body and answers `Ok`, as `HookStore::creates_overwrite`
/// models it.
#[test]
#[ignore = "requires Docker"]
fn a_second_conditional_create_at_the_location_ends_as_the_store_answers() {
    use object_store::{ObjectStoreExt as _, PutMode, PutPayload};
    use spate_test_support::Store;
    let gw = support::store::Gateway::start("job-location");
    let key = object_store::path::Path::from("jobs/a/fingerprint");
    gw.rt.block_on(async {
        gw.client
            .put_opts(
                &key,
                PutPayload::from_static(b"first"),
                PutMode::Create.into(),
            )
            .await
            .expect("the first create");
        let second = gw
            .client
            .put_opts(
                &key,
                PutPayload::from_static(b"second"),
                PutMode::Create.into(),
            )
            .await;
        let stored = gw.client.get(&key).await.unwrap().bytes().await.unwrap();
        match gw.store() {
            Store::Rustfs | Store::Rgw => {
                assert!(
                    matches!(second, Err(object_store::Error::AlreadyExists { .. })),
                    "{second:?}"
                );
                assert_eq!(&stored[..], b"first");
            }
            Store::Garage => {
                assert!(second.is_ok(), "{second:?}");
                assert_eq!(&stored[..], b"second");
            }
        }
    });
}

/// Pins what a lister does on each store when a rival writes another
/// fingerprint between its read and its conditional create. A store that
/// honors `If-None-Match` refuses the create, and the lister fails naming
/// both fingerprints before it publishes. Garage stores the create over the
/// rival's, and the lister publishes.
#[test]
#[ignore = "requires Docker"]
fn a_lister_whose_create_follows_a_rivals_write_ends_as_the_store_answers() {
    use object_store::ObjectStoreExt as _;
    use spate_test_support::Store;
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let gw = support::store::Gateway::start("rival-lister");
    let (store, hooks) = support::location::location_store_over(Arc::clone(&gw.client));
    let theirs = fingerprint(&data, "None", "0a");
    let mine = fingerprint(&data, "Auto", "0a");
    hooks.on_next_create(OnCreate::PutFirst(theirs.clone().into_bytes()));
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let location = format!("s3://{}/jobs/a/", gw.bucket);
    let run = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(&location)), Arc::new(feed));
    let stored = gw.rt.block_on(async {
        let key = object_store::path::Path::from("jobs/a/fingerprint");
        gw.client.get(&key).await.unwrap().bytes().await.unwrap()
    });
    assert_eq!(hooks.create_calls(), 1);
    match gw.store() {
        Store::Rustfs | Store::Rgw => {
            let err = run.unwrap_err().to_string();
            assert!(err.contains(&theirs), "{err}");
            assert!(err.contains(&mine), "{err}");
            assert!(script.published().is_empty());
            assert_eq!(&stored[..], theirs.as_bytes());
        }
        Store::Garage => {
            run.unwrap();
            assert_eq!(script.published().len(), 1);
            assert_eq!(&stored[..], mine.as_bytes());
        }
    }
}

/// Pins that a lister with another fingerprint is refused by its read of the
/// stored one on a real store, before it publishes. On a store that ignores
/// `If-None-Match` the read is the only guard.
#[test]
#[ignore = "requires Docker"]
fn a_lister_with_another_fingerprint_is_refused_by_its_read_on_the_store() {
    use object_store::ObjectStoreExt as _;
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let gw = support::store::Gateway::start("refused-lister");
    let location = format!("s3://{}/jobs/a/", gw.bucket);
    let rt = runtime();
    let (feed, _) = scripted_feed();
    lister_source(&data, &rt, "")
        .with_location_store(Arc::clone(&gw.client))
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "compression: none\n")
        .with_location_store(Arc::clone(&gw.client))
        .list_once(&section("scripted", Some(&location)), Arc::new(feed))
        .unwrap_err()
        .to_string();
    let first = fingerprint(&data, "Auto", "0a");
    assert!(err.contains(&first), "{err}");
    assert!(err.contains(&fingerprint(&data, "None", "0a")), "{err}");
    assert!(script.published().is_empty());
    let stored = gw.rt.block_on(async {
        let key = object_store::path::Path::from("jobs/a/fingerprint");
        gw.client.get(&key).await.unwrap().bytes().await.unwrap()
    });
    assert_eq!(&stored[..], first.as_bytes());
}

/// Pins resume against a real S3 API: after each chosen key the store
/// returned, a lister run publishes exactly the keys the store lists after
/// it, across a page boundary that falls on a zero-byte folder marker and
/// for keys that are directory prefixes, carry characters URL encoding
/// changes, or follow a key since deleted.
#[test]
#[ignore = "requires Docker"]
fn resume_after_each_returned_key_publishes_the_rest() {
    use futures_util::StreamExt as _;
    use object_store::list::{PaginatedListOptions, PaginatedListStore as _};
    use object_store::path::Path as StorePath;
    use object_store::{ObjectStoreExt as _, PutPayload};
    let gw = support::store::Gateway::start("lister-resume");
    let named = [
        "data/a-c",
        "data/a/b/y",
        "data/a/c",
        "data/amp&eq=.ndjson",
        "data/plus+.ndjson",
        "data/q/r",
        "data/q/r/s",
        "data/sp ace.ndjson",
        "data/x/1.ndjson",
        "data/x/2.ndjson",
        "data/\u{e9}.ndjson",
    ];
    // Eight named keys sort before the folder marker, so 991 fillers make
    // it the 1,000th key and the last of the first page.
    let fillers: Vec<String> = (0..991).map(|i| format!("data/f{i:04}")).collect();
    gw.rt.block_on(async {
        for key in named
            .iter()
            .copied()
            .chain(fillers.iter().map(String::as_str))
        {
            gw.client
                .put(
                    &StorePath::parse(key).unwrap(),
                    PutPayload::from_static(b"row\n"),
                )
                .await
                .unwrap_or_else(|e| panic!("the store refused {key}: {e}"));
        }
    });
    gw.put_raw("data/x/", "");

    let first = gw
        .rt
        .block_on(
            gw.s3()
                .list_paginated(Some("data/"), PaginatedListOptions::default()),
        )
        .unwrap();
    let last = first.result.objects.last().unwrap();
    assert_eq!(
        first.result.objects.len(),
        1000,
        "the store pages hold 1,000 keys"
    );
    assert_eq!((last.location.as_ref(), last.size), ("data/x", 0));
    assert!(first.page_token.is_some());

    // The store's own order, with the empty marker dropped as the lister
    // drops it.
    let listed: Vec<String> = gw.rt.block_on(async {
        gw.client
            .list(Some(&StorePath::from("data")))
            .map(|meta| meta.unwrap())
            .filter(|meta| futures_util::future::ready(meta.size > 0))
            .map(|meta| meta.location.to_string())
            .collect()
            .await
    });
    for key in named
        .iter()
        .copied()
        .chain(fillers.iter().map(String::as_str))
    {
        assert!(listed.iter().any(|k| k == key), "the store lists {key}");
    }
    assert_eq!(listed.len(), named.len() + fillers.len());

    let section = section("scripted", Some(&format!("s3://{}/jobs/a/", gw.bucket)));
    let rt = runtime();
    let source = || {
        let section = PipelineYaml::bucket("lister-resume", &gw).source_section();
        S3Source::from_component_config(&section, rt.handle(), line_framer).unwrap()
    };
    let (feed, script) = scripted_feed();
    source().list_once(&section, Arc::new(feed)).unwrap();
    assert_eq!(published_keys(&script), listed);

    let checkpoint = StorePath::from("jobs/a/checkpoint");
    let page_two_first = listed.iter().position(|k| k == "data/x/1.ndjson").unwrap();
    let mut after: Vec<&str> = named.to_vec();
    after.push(fillers.last().unwrap());
    after.push(&listed[page_two_first - 1]);
    for key in after {
        gw.rt
            .block_on(gw.client.put(&checkpoint, PutPayload::from(key.to_owned())))
            .unwrap();
        let (feed, script) = scripted_feed();
        source().list_once(&section, Arc::new(feed)).unwrap();
        let at = listed.iter().position(|k| k == key).unwrap();
        assert_eq!(published_keys(&script), listed[at + 1..], "after {key}");
    }

    // A checkpoint naming a key since deleted resumes after its place.
    gw.rt.block_on(async {
        gw.client
            .put(&checkpoint, PutPayload::from_static(b"data/q/r"))
            .await
            .unwrap();
        gw.client
            .delete(&StorePath::from("data/q/r"))
            .await
            .unwrap();
    });
    let (feed, script) = scripted_feed();
    source().list_once(&section, Arc::new(feed)).unwrap();
    let at = listed.iter().position(|k| k == "data/q/r").unwrap();
    assert_eq!(published_keys(&script), listed[at + 1..]);
}

/// Pins against a real S3 API that a lister run resumed at the checkpoint
/// an uninterrupted run wrote packs the keys after it, across a page
/// boundary, into the units and ids the uninterrupted run published, which
/// holds only where the store lists keys in order.
#[test]
#[ignore = "requires Docker"]
fn a_resumed_lister_run_publishes_the_ids_of_an_uninterrupted_one() {
    use object_store::path::Path as StorePath;
    use object_store::{ObjectStoreExt as _, PutPayload};
    let gw = support::store::Gateway::start("lister-packed-resume");
    let keys: Vec<String> = (0..1200).map(|i| format!("data/k{i:04}")).collect();
    gw.rt.block_on(async {
        for key in &keys {
            gw.client
                .put(
                    &StorePath::from(key.as_str()),
                    PutPayload::from_static(b"row\n"),
                )
                .await
                .unwrap();
        }
    });
    let section = section("scripted", Some(&format!("s3://{}/jobs/a/", gw.bucket)));
    let rt = runtime();
    let source = || {
        let section = PipelineYaml::bucket("lister-resume", &gw).source_section();
        S3Source::from_component_config(&section, rt.handle(), line_framer).unwrap()
    };
    let units = |script: &spate_test::FeedScript| -> Vec<(String, Vec<String>)> {
        script
            .published()
            .iter()
            .map(|u| (u.id.clone(), unit_keys(u)))
            .collect()
    };

    let (feed, script) = scripted_feed();
    source().list_once(&section, Arc::new(feed)).unwrap();
    let whole = units(&script);
    assert_eq!(
        published_keys(&script),
        keys,
        "the store lists keys in order"
    );
    assert!(whole.iter().any(|(_, m)| m.len() >= 2), "{whole:?}");

    // The checkpoint the uninterrupted run wrote after its first thousand
    // keys.
    let at = &keys[999];
    gw.rt
        .block_on(gw.client.put(
            &StorePath::from("jobs/a/checkpoint"),
            PutPayload::from(at.clone()),
        ))
        .unwrap();
    let (feed, script) = scripted_feed();
    source().list_once(&section, Arc::new(feed)).unwrap();
    let after: Vec<(String, Vec<String>)> = whole
        .into_iter()
        .filter(|(_, m)| m.iter().all(|k| k > at))
        .collect();
    assert_eq!(units(&script), after);
}

/// The keys a published unit names, in order.
fn unit_keys(unit: &Unit) -> Vec<String> {
    SplitDescriptor::decode(&unit.body)
        .unwrap()
        .objects
        .into_iter()
        .map(|o| o.key)
        .collect()
}

/// The end marker's body at a file location, if there is one.
fn end_marker(location: &Path) -> Option<String> {
    fs::read_to_string(location.join("end")).ok()
}

/// Whether `body` is an end marker: `run=`, 32 lowercase hex digits and a
/// newline.
fn is_marker(body: &str) -> bool {
    body.strip_prefix("run=")
        .and_then(|rest| rest.strip_suffix('\n'))
        .is_some_and(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

/// Pins a lister run end to end through `list_once`: it publishes two small
/// listed objects as one unit, receives nothing, writes an end marker of at
/// most the location's object cap, and logs the marker with the location
/// and the unit and object counts.
#[test]
fn a_lister_run_publishes_every_unit_and_an_end_marker() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    fs::write(data.join("b.ndjson"), lines_bytes(&recs("b", 5))).unwrap();
    let (location, path) = file_location(&dir);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    script.deliver(unit_over(&data, "a.ndjson"));
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        lister_source(&data, &rt, "")
            .list_once(&section("scripted", Some(&location)), Arc::new(feed))
            .unwrap();
    });
    assert_eq!(script.published().len(), 1);
    let mut keys = published_keys(&script);
    keys.sort();
    assert_eq!(keys.len(), 2);
    assert!(
        keys[0].ends_with("a.ndjson") && keys[1].ends_with("b.ndjson"),
        "{keys:?}"
    );
    assert!(
        script.delivered().is_empty(),
        "a lister run receives nothing"
    );
    let end = end_marker(&path).expect("an end marker");
    assert!(is_marker(&end), "{end:?}");
    assert!(end.len() <= 4096);
    assert!(
        lines.iter().any(|l| l.contains("INFO")
            && l.contains("end marker")
            && l.contains(&location)
            && l.contains("units=1")
            && l.contains("objects=2")),
        "{lines:#?}"
    );
}

/// Pins that a lister run whose unit the feed refuses fails as fatal,
/// naming the refused unit's first object, and leaves no end marker, though
/// an earlier run at the location left one.
#[test]
fn a_refused_unit_withholds_the_end_marker() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    fs::write(data.join("b.ndjson"), lines_bytes(&recs("b", 5))).unwrap();
    let (location, path) = file_location(&dir);
    let rt = runtime();
    let (feed, script) = scripted_feed();
    let feed: Arc<dyn Feed> = Arc::new(feed);
    lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), Arc::clone(&feed))
        .unwrap();
    assert!(end_marker(&path).is_some(), "the first run leaves a marker");

    script.refuse_next_publish(spate_core::feed::FeedErrorKind::Refused);
    let err = lister_source(&data, &rt, "")
        .list_once(&section("scripted", Some(&location)), feed)
        .unwrap_err();
    let (class, reason) = (err.class(), err.reason());
    assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err}");
    // The first run published one unit.
    let refused = unit_keys(&script.published()[1]).remove(0);
    assert!(reason.contains(&refused), "{reason}");
    assert_eq!(end_marker(&path), None);
}

/// Pins that a lister run refuses the in-process feed before any store
/// request.
#[test]
fn a_lister_run_refuses_the_in_process_feed() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let (store, hooks) = location_store();
    let feed = MemoryFeed::new();
    let err = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("memory", None), Arc::new(feed.clone()))
        .unwrap_err();
    let (class, reason) = (err.class(), err.reason());
    assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(reason.contains("durable feed"), "{reason}");
    assert_eq!(feed.counts().visible, 0, "nothing is published");
    assert_eq!(hooks.request_calls(), 0);
}

/// Pins that a lister run refuses a feed other than the one the section
/// names, naming both, before any store request.
#[test]
fn a_lister_run_refuses_a_feed_the_section_does_not_name() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let (store, hooks) = location_store();
    let feed = MemoryFeed::new();
    let err = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed.clone()))
        .unwrap_err();
    let (class, reason) = (err.class(), err.reason());
    assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(
        reason.contains("`scripted`") && reason.contains("`memory`"),
        "{reason}"
    );
    assert_eq!(feed.counts().visible, 0, "nothing is published");
    assert_eq!(hooks.request_calls(), 0);
}

/// Pins that a lister run called from a thread in a Tokio runtime context
/// refuses: from async code, where blocking on the I/O handle would panic,
/// from a `spawn_blocking` closure and under a `Handle::enter` guard.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "awaited here; the listing ends on its own"
)]
fn a_lister_run_called_from_async_code_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (location, _) = file_location(&dir);
    let rt = runtime();
    let caller = runtime();
    let refused = |outcome: Result<(), spate_core::error::SourceError>,
                   script: &spate_test::FeedScript| {
        let err = outcome.unwrap_err();
        let (class, reason) = (err.class(), err.reason());
        assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err}");
        assert!(reason.contains("Tokio runtime context"), "{reason}");
        assert!(script.published().is_empty());
    };

    let source = lister_source(&data, &rt, "");
    let (feed, script) = scripted_feed();
    let section_here = section("scripted", Some(&location));
    let outcome = caller.block_on(async { source.list_once(&section_here, Arc::new(feed)) });
    refused(outcome, &script);

    let source = lister_source(&data, &rt, "");
    let (feed, script) = scripted_feed();
    let section_here = section("scripted", Some(&location));
    let outcome = caller.block_on(async move {
        tokio::task::spawn_blocking(move || source.list_once(&section_here, Arc::new(feed)))
            .await
            .unwrap()
    });
    refused(outcome, &script);

    let source = lister_source(&data, &rt, "");
    let (feed, script) = scripted_feed();
    let _guard = caller.handle().enter();
    let outcome = source.list_once(&section("scripted", Some(&location)), Arc::new(feed));
    refused(outcome, &script);
}

/// A solo pipeline on the in-process feed the runtime builds from the
/// file, over `data` behind `store`.
fn launch_solo(data: &Path, store: Arc<dyn object_store::ObjectStore>) -> Launched {
    let yaml = PipelineYaml::file("s3-solo-lister", data)
        .section("feed:\n  memory: {}\n")
        .build();
    launch_customized(
        &yaml,
        test_options(),
        |_| {},
        move |source, _io| source.with_store(store),
    )
}

/// Pins that a solo run on the in-process feed lists its prefix once and
/// reads it, and that a restart lists and reads the whole prefix again.
#[test]
fn a_restarted_solo_run_lists_from_the_beginning() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let a = recs("a", 5);
    let b = recs("b", 5);
    fs::write(data.join("a.ndjson"), lines_bytes(&a)).unwrap();

    let (store, spy) = spying_local_store(SpyOptions::default());
    let l = launch_solo(&data, store);
    wait_until(HANG, "the first run reads a.ndjson", || {
        sorted(captured_rows(&l.script)) == sorted(a.clone())
    });
    stop(&l);
    assert_eq!(spy.list_calls(), 1);

    fs::write(data.join("b.ndjson"), lines_bytes(&b)).unwrap();
    let (store, spy) = spying_local_store(SpyOptions::default());
    let l = launch_solo(&data, store);
    let both: Vec<String> = a.iter().chain(&b).cloned().collect();
    wait_until(HANG, "the restart reads both objects", || {
        sorted(captured_rows(&l.script)) == sorted(both.clone())
    });
    stop(&l);
    assert_eq!(spy.list_calls(), 1);
}

/// Pins that a solo run on the in-process feed warns once that it lists the
/// prefix from the beginning after a restart, in place of the warning that
/// it publishes nothing, and that a run on another feed does not.
#[test]
fn a_solo_run_warns_that_it_lists_from_the_beginning() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let solo = "lists and reads the prefix from the beginning";
    for (backend, feed) in [
        ("memory", Arc::new(MemoryFeed::new()) as Arc<dyn Feed>),
        ("scripted", Arc::new(scripted_feed().0) as Arc<dyn Feed>),
    ] {
        let mut source = lister_source(&data, &rt, "");
        source
            .configure_feed(
                &section(backend, None),
                feed,
                spate_core::feed::FeedOrigin::Section,
            )
            .unwrap();
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            source
                .open(SourceCtx::new(Checkpointer::new().handle()))
                .unwrap();
        });
        let warned = lines.iter().filter(|l| l.contains(solo)).count();
        let silent = lines
            .iter()
            .any(|l| l.contains("reads the units and storage notifications published to it"));
        if backend == "memory" {
            assert_eq!(warned, 1, "{lines:#?}");
            assert!(!silent, "{lines:#?}");
        } else {
            assert_eq!(warned, 0, "{lines:#?}");
            assert!(silent, "{lines:#?}");
        }
        assert!(!lines.iter().any(|l| l.contains("EPHEMERAL")), "{lines:#?}");
    }
}

/// Pins that a solo run reads a listed unit while its listing is still
/// running, the first sixteen small objects filling one unit, and reads
/// every row once after the listing ends.
#[test]
fn a_solo_run_reads_while_it_lists() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let mut all = Vec::new();
    for i in 0..17 {
        let rows = recs(&format!("o{i}"), 2);
        fs::write(data.join(format!("o{i:02}.ndjson")), lines_bytes(&rows)).unwrap();
        all.extend(rows);
    }
    let (store, spy) = spying_local_store(SpyOptions {
        list_gate: Some(16),
        ..SpyOptions::default()
    });
    let feed = MemoryFeed::new();
    let yaml = PipelineYaml::file("s3-solo-lister", &data)
        .section("feed:\n  memory: {}\n")
        .build();
    let l = launch_with_feed(
        &yaml,
        test_options(),
        |_| {},
        Arc::new(feed.clone()),
        move |source, _io| source.with_store(store),
    );
    wait_until(
        HANG,
        "the first unit is read while the listing is held",
        || feed.counts().acknowledged >= 1 && spy.held_lists() == 1,
    );
    spy.release_lists();
    wait_until(HANG, "both units are read", || {
        feed.counts().acknowledged == 2
    });
    stop(&l);
    assert_eq!(sorted(captured_rows(&l.script)), sorted(all));
}

/// Pins end to end that a solo run reads four small objects as one unit:
/// the feed acknowledges one unit, every row arrives once, and each object
/// is read in one GET.
/// Regression for #1483.
#[test]
fn a_solo_run_reads_small_objects_as_one_unit() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let mut all = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let rows = recs(name, 3);
        fs::write(data.join(format!("{name}.ndjson")), lines_bytes(&rows)).unwrap();
        all.extend(rows);
    }
    let (store, spy) = spying_local_store(SpyOptions::default());
    let feed = MemoryFeed::new();
    let yaml = PipelineYaml::file("s3-solo-packed", &data)
        .section("feed:\n  memory: {}\n")
        .build();
    let l = launch_with_feed(
        &yaml,
        test_options(),
        |_| {},
        Arc::new(feed.clone()),
        move |source, _io| source.with_store(store),
    );
    wait_until(HANG, "every row is written", || {
        captured_rows(&l.script).len() == all.len() && feed.counts().acknowledged >= 1
    });
    stop(&l);
    assert_eq!(
        feed.counts().acknowledged,
        1,
        "one unit for the four objects"
    );
    assert_eq!(sorted(captured_rows(&l.script)), sorted(all));
    let mut objects: Vec<String> = spy.gets().iter().map(|g| g.object().to_owned()).collect();
    objects.sort();
    assert_eq!(objects, ["a.ndjson", "b.ndjson", "c.ndjson", "d.ndjson"]);
}

/// A scripted feed that names itself `memory`, so a section naming the
/// in-process feed runs its solo lister over the script.
struct AsMemoryFeed(ScriptedFeed);

impl Feed for AsMemoryFeed {
    fn component_type(&self) -> &str {
        "memory"
    }
    fn set_waker(&self, waker: FeedWaker) {
        self.0.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.0.receive(max)
    }
    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.renew(receipt)
    }
    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.acknowledge(receipt)
    }
    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        self.0.fail(receipt, reason)
    }
    fn publish(&self, unit: Unit) -> Confirmation {
        self.0.publish(unit)
    }
    fn read_depth(&self, of: spate_core::feed::DepthOf) -> Option<spate_core::feed::DepthReading> {
        self.0.read_depth(of)
    }
    fn hands_back(&self) -> bool {
        self.0.hands_back()
    }
    fn stop_receiving(&self) {
        self.0.stop_receiving();
    }
    fn hand_back(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.hand_back(receipt)
    }
    fn close(&self, within: Duration) -> Option<Confirmation> {
        self.0.close(within)
    }
}

/// Pins that a solo run stopped once it has received its first listed unit
/// acknowledges that unit and receives no other unit its lister published.
#[test]
fn a_stopping_solo_run_receives_nothing_more_from_its_lister() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    stage_two_ranges(&data, "a.ndjson");
    fs::write(data.join("b.ndjson"), lines_bytes(&recs("b", 2))).unwrap();
    fs::write(data.join("c.ndjson"), lines_bytes(&recs("c", 2))).unwrap();
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    let yaml = PipelineYaml::file("s3-solo-stop", &data)
        .section("feed:\n  memory: {}\n  units_held: 1\n")
        .build();
    let l = launch_with_feed_on_clock(
        &yaml,
        test_options(),
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
        Arc::new(AsMemoryFeed(feed)),
        TestClock::frozen(),
        |source, _io| source,
    );
    // The lister cuts `a.ndjson` into two range units, and `b` and `c`
    // share a unit unless `a` lists between them.
    wait_until(HANG, "the lister publishes the prefix", || {
        let keys = published_keys(&script);
        let named = |name: &str| keys.iter().filter(|k| k.ends_with(name)).count();
        named("a.ndjson") == 2 && named("b.ndjson") == 1 && named("c.ndjson") == 1
    });
    wait_until(HANG, "the first write is held", || {
        l.script.held_writes() == 1
    });
    l.shutdown.trigger();
    wait_until(HANG, "the stop begins", || {
        script.stop_receiving_calls() == 1
    });
    l.script.release_writes();
    assert_eq!(exit(&l).state, ExitState::Completed);
    assert_eq!(script.delivered().len(), 1, "received after the stop began");
    assert!(script.handed_back().is_empty());
    assert_eq!(script.acknowledged().len(), 1);
}

/// Pins that a solo run stops at a shutdown while its listing never ends.
#[test]
fn a_solo_run_stops_while_its_lister_lists() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, spy) = spying_local_store(SpyOptions {
        list_gate: Some(0),
        ..SpyOptions::default()
    });
    // The stop runs on a frozen clock, so the drain deadline never gives up
    // a teardown that waits on the lister: only the lister ending lets the
    // run exit.
    let yaml = PipelineYaml::file("s3-solo-lister", &data)
        .section("feed:\n  memory: {}\n")
        .build();
    let l = launch_customized_on_clock(
        &yaml,
        test_options(),
        |_| {},
        TestClock::frozen(),
        move |source, _io| source.with_store(store),
    );
    wait_until(HANG, "the listing is held", || spy.held_lists() == 1);
    stop(&l);
}

/// Pins that dropping a solo source ends its lister, though the I/O runtime
/// lives on.
#[test]
fn a_dropped_solo_source_stops_its_lister() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let (store, spy) = spying_local_store(SpyOptions {
        list_gate: Some(0),
        ..SpyOptions::default()
    });
    let mut source = lister_source(&data, &rt, "").with_store(store);
    source
        .configure_feed(
            &section("memory", None),
            Arc::new(MemoryFeed::new()),
            spate_core::feed::FeedOrigin::Section,
        )
        .unwrap();
    source
        .open(SourceCtx::new(Checkpointer::new().handle()))
        .unwrap();
    wait_until(HANG, "the listing is held", || spy.held_lists() == 1);
    drop(source);
    wait_until(HANG, "the listing is dropped", || spy.held_lists() == 0);
}

/// Pins that a solo run asks for a listing page again when the S3 client
/// reports a failure it does not retry itself, here a page cut short.
#[test]
fn a_solo_run_asks_for_a_failed_page_again() {
    let page = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
    let (endpoint, heads) = spate_test_support::interrupted_listing_server(
        vec![page.to_owned()],
        "200 OK",
        "<ListBucketResult>",
    );
    let yaml = PipelineYaml::endpoint("s3-solo-page-again", &endpoint).build();
    let l = launch(&yaml, test_options());
    assert_eq!(exit(&l).state, ExitState::Completed);
    assert_eq!(heads.queries().len(), 2);
}

/// Pins that a solo run whose listing fails ends as failed, naming the
/// listing, though the store error is retryable.
#[test]
fn a_failed_solo_listing_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, _spy) = spying_local_store(SpyOptions {
        list_fails: true,
        ..SpyOptions::default()
    });
    let l = launch_solo(&data, store);
    let reason = failure_reason(&exit(&l));
    assert!(
        reason.contains(
            "source error (Fatal): the solo run's lister failed: source error (Retryable): listing"
        ),
        "{reason}"
    );
}

/// The in-process feed, except that a publish panics.
struct PanickingPublishFeed(MemoryFeed);

impl Feed for PanickingPublishFeed {
    fn component_type(&self) -> &str {
        self.0.component_type()
    }
    fn set_waker(&self, waker: FeedWaker) {
        self.0.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        self.0.receive(max)
    }
    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.renew(receipt)
    }
    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        self.0.acknowledge(receipt)
    }
    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        self.0.fail(receipt, reason)
    }
    fn publish(&self, _unit: Unit) -> Confirmation {
        panic!("the feed panics on publish");
    }

    fn read_depth(&self, of: spate_core::feed::DepthOf) -> Option<spate_core::feed::DepthReading> {
        self.0.read_depth(of)
    }
}

/// Pins that a solo run whose lister task panics ends as failed, naming
/// the lister, and does not go on reading an empty feed.
#[test]
fn a_panicked_solo_lister_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let (store, _spy) = spying_local_store(SpyOptions::default());
    let yaml = PipelineYaml::file("s3-solo-lister", &data)
        .section("feed:\n  memory: {}\n")
        .build();
    let l = launch_with_feed(
        &yaml,
        test_options(),
        |_| {},
        Arc::new(PanickingPublishFeed(MemoryFeed::new())),
        move |source, _io| source.with_store(store),
    );
    let reason = failure_reason(&exit(&l));
    assert!(reason.contains("lister ended"), "{reason}");
    assert!(reason.contains("the feed panics on publish"), "{reason}");
}

/// Pins that a listing failed by a retryable store error fails a lister
/// run as retryable, the class of its store error.
#[test]
fn a_retryable_listing_error_fails_the_lister_run_as_retryable() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let (data_store, _spy) = spying_local_store(SpyOptions {
        list_fails: true,
        ..SpyOptions::default()
    });
    let (store, _hooks) = location_store();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_store(data_store)
        .with_location_store(store)
        .list_once(&section("scripted", Some(LOCATION)), Arc::new(feed))
        .unwrap_err();
    let (class, reason) = (err.class(), err.reason());
    assert_eq!(class, spate_core::error::ErrorClass::Retryable, "{err}");
    assert!(reason.contains("listing"), "{reason}");
    assert!(script.published().is_empty());
}

/// Pins that a lister run refuses a `location` that does not parse as
/// fatal, before any store request.
#[test]
fn a_lister_run_refuses_a_location_that_does_not_parse() {
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    fs::write(data.join("a.ndjson"), lines_bytes(&recs("a", 5))).unwrap();
    let rt = runtime();
    let (store, hooks) = location_store();
    let (feed, script) = scripted_feed();
    let err = lister_source(&data, &rt, "")
        .with_location_store(store)
        .list_once(&section("scripted", Some("no scheme here")), Arc::new(feed))
        .unwrap_err();
    let (class, reason) = (err.class(), err.reason());
    assert_eq!(class, spate_core::error::ErrorClass::Fatal, "{err}");
    assert!(reason.contains("is not a URL"), "{reason}");
    assert!(script.published().is_empty());
    assert_eq!(hooks.request_calls(), 0);
}
