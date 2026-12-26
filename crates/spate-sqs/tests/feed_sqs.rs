//! The SQS feed against ElasticMQ: the S3 source reads units from a real
//! queue through a `feed: { sqs: … }` section, and the queue's own counts
//! show when a unit is deleted, renewed or handed back.
//!
//! Every test needs Docker and is `#[ignore]`d. Run them with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-sqs --all-features --locked \
//!   --run-ignored ignored-only
//! ```
//!
//! At a 6 s visibility the long-poll wait is 2 s and the renewal period 2 s,
//! so a unit that arrives at the end of a poll still has 2 s above the
//! threshold under which the feed drops it unseen.

use spate_core::clock::tokio::TestClock as IoTestClock;
use spate_core::clock::{Clock as _, SystemClock, TestClock};
use spate_core::config::{FeedSection, PipelineConfig};
use spate_core::error::{ConnectError, ConnectErrorKind};
use spate_core::feed::{Feed, STOP_RESERVE, Unit, wake_channel};
use spate_core::pipeline::ExitState;
use spate_json::JsonFormat;
use spate_object_store::s3::S3Source;
use spate_sqs::{SqsFeed, SqsFeedConfig, SqsStoreConfig};
use spate_test::{HANG, SinkScript, WriteOutcome, wait_for_value, wait_until};
use spate_test_s3_feed::{
    CHECKPOINT, DRAIN_TIMEOUT, STEP, TWO_RANGES, assert_stalled, data_dir, file_source, publish,
    recs, sorted, stage, two_range_unit, written,
};
use spate_test_support::ElasticMq;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// The visibility period of the pipeline tests. The feed renews a held unit
/// every third of it on the real clock, so a runner that stalls the I/O
/// runtime for about 4 s lets SQS redeliver: the test then fails, and cannot
/// pass falsely.
const VISIBILITY: Duration = Duration::from_secs(6);

/// Creates `name` with a dead-letter queue of its own, five receives before
/// a unit moves there, and returns the queue's URL.
fn queue_with_dead_letter(mq: &ElasticMq, name: &str) -> String {
    let dead = mq.create_queue(&format!("{name}-dlq")).unwrap();
    let arn = queue_arn(mq, &dead);
    let policy = format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"5"}}"#);
    let queue = mq
        .create_queue_with_attributes(name, &[("RedrivePolicy", &policy)])
        .unwrap();
    format!("{}{queue}", mq.endpoint())
}

/// The approximate visible and in-flight counts of `queue`, read again within
/// [`HANG`].
fn queue_counts(mq: &ElasticMq, queue: &str) -> (u64, u64) {
    wait_for_value(
        HANG,
        &format!("the counts of {queue}"),
        || mq.approximate_counts(queue),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}

/// The ARN of `queue`, read again within [`HANG`].
fn queue_arn(mq: &ElasticMq, queue: &str) -> String {
    wait_for_value(
        HANG,
        &format!("the ARN of {queue}"),
        || mq.queue_arn(queue),
        Result::is_ok,
    )
    .expect("the wait ends on a read")
}

/// The path part of a queue URL, as the ElasticMQ helpers take it.
fn path_of(url: &str) -> &str {
    let rest = url.split_once("://").unwrap().1;
    &rest[rest.find('/').unwrap()..]
}

/// The `stores:` and `feed:` sections of a feed reading `queue_url` at
/// `visibility` through an `sqs` store calling `mq`, with `extra` appended
/// to the `feed:` section.
fn feed_yaml(mq: &ElasticMq, queue_url: &str, visibility: Duration, extra: &str) -> String {
    format!(
        "stores:\n  work-queue:\n    sqs:\n      region: eu-west-2\n      endpoint: \"{}\"\n\
         feed:\n  store: work-queue\n  sqs:\n    queue_url: \"{queue_url}\"\n    \
         visibility: {}s\n{extra}",
        mq.endpoint(),
        visibility.as_secs()
    )
}

/// The feed `section` names, connected through the `sqs` store it names with
/// ElasticMQ's static access key.
fn connect_section(
    section: &FeedSection,
    io: &tokio::runtime::Handle,
) -> Result<SqsFeed, ConnectError> {
    let store = section.backend().store_of("sqs")?;
    SqsFeed::connect_with_static_credentials(
        SqsFeedConfig::from_section(section)?,
        SqsStoreConfig::from_component_config(store)?,
        io,
        "test",
        "test",
    )
}

/// The `feed:` section of a pipeline file holding `feed_section`, loaded
/// with the stores it names.
fn loaded_feed(feed_section: &str) -> FeedSection {
    let yaml = pipeline_yaml(Path::new("/nonexistent"), "", feed_section, CHECKPOINT);
    PipelineConfig::from_str(&yaml).unwrap().feed.unwrap()
}

/// A pipeline reading `data` through the SQS feed its `feed:` section names.
type Worker = spate_test_s3_feed::Worker<SqsFeed>;

/// Launch a worker with one record per source batch and one row per sink
/// write, so an object's records span several writes. `pre` scripts the sink
/// before data flows.
fn launch(data: &Path, feed_section: &str, pre: impl FnOnce(&SinkScript)) -> Worker {
    launch_with_source(data, "", feed_section, pre)
}

/// [`launch`] with `source_extra` appended to the `s3:` source section.
fn launch_with_source(
    data: &Path,
    source_extra: &str,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    launch_customized(
        data,
        source_extra,
        feed_section,
        pre,
        |source| source,
        CHECKPOINT,
        None,
    )
}

/// [`launch_with_source`], with the stop timed on `clock` and the feed's
/// close on a frozen clock of its own.
fn launch_stopping(
    data: &Path,
    source_extra: &str,
    feed_section: &str,
    clock: &Arc<TestClock>,
    pre: impl FnOnce(&SinkScript),
) -> Worker {
    launch_customized(
        data,
        source_extra,
        feed_section,
        pre,
        |source| source,
        CHECKPOINT,
        Some(Arc::clone(clock)),
    )
}

/// The pipeline file every worker and lister run reads, with `checkpoint` as
/// its `checkpoint:` section.
fn pipeline_yaml(data: &Path, source_extra: &str, feed_section: &str, checkpoint: &str) -> String {
    spate_test_s3_feed::pipeline_yaml(&file_source(data, source_extra), feed_section, checkpoint)
}

/// [`launch_with_source`], with `customize` applied to the source, the
/// `checkpoint:` section `checkpoint`, and the stop timed on `stop_clock`
/// when one is given. The feed's close is then on a frozen clock, so a slow
/// runner does not end it.
fn launch_customized(
    data: &Path,
    source_extra: &str,
    feed_section: &str,
    pre: impl FnOnce(&SinkScript),
    customize: impl FnOnce(S3Source) -> S3Source,
    checkpoint: &str,
    stop_clock: Option<Arc<TestClock>>,
) -> Worker {
    let on_test_clock = stop_clock.is_some();
    spate_test_s3_feed::launch_customized(
        |section, io| {
            let feed = connect_section(section, io)?;
            Ok(if on_test_clock {
                feed.with_close_clock(IoTestClock::frozen())
            } else {
                feed
            })
        },
        &file_source(data, source_extra),
        feed_section,
        pre,
        customize,
        checkpoint,
        stop_clock,
    )
}

/// Pins INV-1 on SQS: while the unit's last write is held past two
/// visibility periods, the queue never reports the unit gone; once the write
/// succeeds the unit is deleted with every row written.
#[test]
#[ignore = "requires Docker"]
fn a_unit_is_deleted_only_after_its_last_record_is_acknowledged() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "deleted");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("d", 3);
    let unit = stage(&data, "d.ndjson", &rows);

    let worker = launch(&data, &feed_yaml(&mq, &url, VISIBILITY, ""), |sink| {
        sink.enqueue_global(WriteOutcome::ok());
        sink.enqueue_global(WriteOutcome::ok());
        sink.enqueue_global(WriteOutcome::ok().held());
    });
    publish(&*worker.feed, unit);
    wait_until(HANG, "the last write is held", || {
        worker.script.held_writes() == 1
    });

    // Elapsed time is the property: the hold outlasts two visibility periods.
    for _ in 0..24 {
        std::thread::sleep(Duration::from_millis(500));
        let counts = queue_counts(&mq, path_of(&url));
        assert_ne!(
            counts,
            (0, 0),
            "the unit was deleted while its last write was held"
        );
    }
    worker.script.release_writes();
    wait_for_value(
        HANG,
        "the unit is deleted",
        || mq.approximate_counts(path_of(&url)),
        |counts| *counts == Ok((0, 0)),
    )
    .expect("the wait ends on a read");
    assert_eq!(written(&worker.script), sorted(rows));
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins INV-1 for a unit read in two byte ranges: while the last write is
/// held the queue still holds the unit, and once it succeeds the unit is
/// deleted with every row of both ranges written once.
#[test]
#[ignore = "requires Docker"]
fn a_unit_read_in_ranges_is_deleted_after_its_last_range_is_acknowledged() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "ranged");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (unit, rows) = two_range_unit(&data, "r");

    let worker = launch_with_source(
        &data,
        TWO_RANGES,
        &feed_yaml(&mq, &url, Duration::from_secs(300), ""),
        |sink| {
            for _ in 1..rows.len() {
                sink.enqueue_global(WriteOutcome::ok());
            }
            sink.enqueue_global(WriteOutcome::ok().held());
        },
    );
    publish(&*worker.feed, unit);
    wait_until(HANG, "the last write is held", || {
        worker.script.held_writes() == 1 && worker.script.writes().len() == rows.len()
    });
    assert_ne!(
        queue_counts(&mq, path_of(&url)),
        (0, 0),
        "the unit was deleted while a range's last write was held"
    );
    worker.script.release_writes();
    wait_for_value(
        HANG,
        "the unit is deleted",
        || mq.approximate_counts(path_of(&url)),
        |counts| *counts == Ok((0, 0)),
    )
    .expect("the wait ends on a read");
    assert_eq!(
        written(&worker.script),
        sorted(rows),
        "each row written once"
    );
    assert_eq!(worker.recording.deliveries(), [1]);
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that the units of a worker that stops without handing them back
/// return only when their visibility lapses. The second worker reads the unit
/// as its second delivery.
#[test]
#[ignore = "requires Docker"]
fn a_unit_whose_worker_is_killed_mid_read_is_delivered_again() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "killed");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("k", 3);
    let unit = stage(&data, "k.ndjson", &rows);

    // One unit held, so A's last receive leaves no long poll in flight.
    let a = launch(
        &data,
        &feed_yaml(&mq, &url, VISIBILITY, "  units_held: 1\n"),
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
    );
    // A's receive comes after the publish, so SQS hides the unit until at
    // least one visibility period after this instant.
    let published = SystemClock.now();
    publish(&*a.feed, unit);
    wait_until(HANG, "A holds the unit's write", || {
        a.script.held_writes() == 1
    });
    let b = launch(&data, &feed_yaml(&mq, &url, VISIBILITY, ""), |_| {});
    a.feed.abandon();
    let abandoned = SystemClock.now();

    wait_until(HANG, "B receives the unit", || {
        b.recording.first_seen().is_some()
    });
    let (deliveries, seen) = b.recording.first_seen().unwrap();
    assert_eq!(deliveries, 2, "B reads the unit's second delivery");
    // Elapsed time is the property: SQS returns the unit only once its
    // visibility lapses on the queue.
    let after = seen.duration_since(published);
    assert!(
        after >= VISIBILITY,
        "the unit returned {after:?} after it was published, {:?} after A stopped, \
         before its visibility lapsed",
        seen.duration_since(abandoned)
    );
    wait_for_value(
        HANG,
        "B writes every row and the unit is deleted",
        || {
            let all = written(&b.script) == sorted(rows.clone());
            mq.approximate_counts(path_of(&url))
                .map(|counts| (all, counts))
        },
        |read| *read == Ok((true, (0, 0))),
    )
    .expect("the wait ends on a read");

    a.script.release_writes();
    let _ = a.stop();
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Pins that the feed renews a held unit while the sink stalls for more than
/// three visibility periods: SQS never delivers it again, and each row is
/// written once.
#[test]
#[ignore = "requires Docker"]
fn held_units_are_renewed_while_the_sink_stalls() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "renewed");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("r", 3);
    let unit = stage(&data, "r.ndjson", &rows);

    let worker = launch(&data, &feed_yaml(&mq, &url, VISIBILITY, ""), |sink| {
        sink.enqueue_global(WriteOutcome::ok().held());
    });
    publish(&*worker.feed, unit);
    wait_until(HANG, "the first write is held", || {
        worker.script.held_writes() == 1
    });
    // Elapsed time is the property: the stall outlasts three visibility
    // periods.
    std::thread::sleep(Duration::from_secs(20));
    assert_eq!(
        worker.recording.deliveries(),
        [1],
        "the unit was delivered again during the stall"
    );
    worker.script.release_writes();
    wait_for_value(
        HANG,
        "the unit is deleted",
        || mq.approximate_counts(path_of(&url)),
        |counts| *counts == Ok((0, 0)),
    )
    .expect("the wait ends on a read");
    let got = written(&worker.script);
    assert_eq!(got, sorted(rows), "each row written once");
    assert_eq!(worker.recording.deliveries(), [1]);
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that a stopping worker reads its unit to its end inside the drain
/// deadline: with the reserve never reached, the unit is read whole after the
/// stop, written once, never handed back, and deleted by the close before the
/// run exits.
#[test]
#[ignore = "requires Docker"]
fn a_stopping_worker_finishes_units_inside_the_drain_deadline() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "finished");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (unit, rows) = two_range_unit(&data, "f");
    let clock = TestClock::frozen();
    let worker = launch_stopping(
        &data,
        TWO_RANGES,
        &feed_yaml(&mq, &url, Duration::from_secs(300), ""),
        &clock,
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
    );
    publish(&*worker.feed, unit);
    wait_until(HANG, "the first write is held", || {
        worker.script.held_writes() == 1
    });
    assert!(worker.script.writes().len() < rows.len());
    worker.shutdown.trigger();
    wait_until(HANG, "the stop begins", || {
        worker.recording.stop_receiving_calls() == 1
    });
    worker.script.release_writes();
    let report = worker.run.wait_exit(HANG).expect("the run exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        written(&worker.script),
        sorted(rows),
        "each row written once"
    );
    assert_eq!(worker.recording.deliveries(), [1]);
    assert!(worker.recording.handed_back().is_empty());
    assert_eq!(worker.recording.closes().len(), 1);
    assert_eq!(
        queue_counts(&mq, path_of(&url)),
        (0, 0),
        "the unit is deleted by the time the run exits"
    );
}

/// Pins that a stopping worker hands back at the reserve the unit it has not
/// finished, and SQS hands it to another worker at once: at a 300 s
/// visibility the peer receives it as its second delivery, long before the
/// visibility would return it, and writes every row.
#[test]
#[ignore = "requires Docker"]
fn a_stopping_worker_hands_back_what_it_still_holds_at_once() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "handed");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (unit, rows) = two_range_unit(&data, "h");
    let section = feed_yaml(&mq, &url, Duration::from_secs(300), "");
    // One unit held, so A has no receive in flight to take the unit back.
    let held_one = feed_yaml(&mq, &url, Duration::from_secs(300), "  units_held: 1\n");
    let clock = TestClock::frozen();
    let a = launch_stopping(&data, TWO_RANGES, &held_one, &clock, |sink| {
        sink.enqueue_global(WriteOutcome::ok().held());
    });
    publish(&*a.feed, unit);
    wait_until(HANG, "A holds the unit's first write", || {
        a.script.held_writes() == 1
    });
    let b = launch_with_source(&data, TWO_RANGES, &section, |_| {});
    a.shutdown.trigger();
    wait_until(HANG, "A's stop begins", || {
        a.recording.stop_receiving_calls() == 1
    });
    clock.advance(DRAIN_TIMEOUT - STOP_RESERVE);
    let receipt = a.recording.receipts()[0];
    wait_until(HANG, "A hands the unit back", || {
        a.recording.handed_back() == [receipt]
    });
    a.script.release_writes();
    wait_until(HANG, "B receives the unit", || {
        b.recording.first_seen().is_some()
    });
    assert_eq!(b.recording.deliveries(), [2]);
    let report = a.run.wait_exit(HANG).expect("A exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    wait_for_value(
        HANG,
        "B writes every row and the unit is deleted",
        || {
            let all = written(&b.script) == sorted(rows.clone());
            mq.approximate_counts(path_of(&url))
                .map(|counts| (all, counts))
        },
        |read| *read == Ok((true, (0, 0))),
    )
    .expect("the wait ends on a read");
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Pins that a unit the stopping worker's own receive takes back after its
/// hand-back is handed back again before the worker exits: at a 300 s
/// visibility, a peer started after the exit receives it as its third
/// delivery, long before the visibility would return it.
#[test]
#[ignore = "requires Docker"]
fn a_unit_a_stopping_worker_receives_again_is_handed_back_again() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "again");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (unit, rows) = two_range_unit(&data, "a");
    let section = feed_yaml(&mq, &url, Duration::from_secs(300), "  units_held: 4\n");
    let clock = TestClock::frozen();
    // A holds room past the unit's two lanes, so its 20 s receive is in
    // flight when it hands the unit back, and no other worker is receiving.
    let a = launch_stopping(&data, TWO_RANGES, &section, &clock, |sink| {
        sink.enqueue_global(WriteOutcome::ok().held());
    });
    publish(&*a.feed, unit);
    wait_until(HANG, "A holds the unit's first write", || {
        a.script.held_writes() == 1
    });
    a.shutdown.trigger();
    wait_until(HANG, "A's stop begins", || {
        a.recording.stop_receiving_calls() == 1
    });
    clock.advance(DRAIN_TIMEOUT - STOP_RESERVE);
    wait_until(HANG, "A hands the unit back", || {
        !a.recording.handed_back().is_empty()
    });
    a.script.release_writes();
    let report = a.run.wait_exit(HANG).expect("A exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let b = launch_with_source(&data, TWO_RANGES, &section, |_| {});
    wait_until(HANG, "B receives the unit", || {
        b.recording.first_seen().is_some()
    });
    assert_eq!(b.recording.deliveries(), [3]);
    wait_for_value(
        HANG,
        "B writes every row and the unit is deleted",
        || {
            let all = written(&b.script) == sorted(rows.clone());
            mq.approximate_counts(path_of(&url))
                .map(|counts| (all, counts))
        },
        |read| *read == Ok((true, (0, 0))),
    )
    .expect("the wait ends on a read");
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Pins the order of a stop on SQS inside the drain timeout: the unit not
/// finished at the reserve is handed back, the sink drains the finished one,
/// and the close deletes it, with no clock moved past the reserve. At a 300 s
/// visibility the queue then holds only the handed-back unit, visible.
#[test]
#[ignore = "requires Docker"]
fn the_hand_back_and_sink_drain_finish_inside_the_drain_timeout() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "drained");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let finished = stage(&data, "f.ndjson", &recs("f", 1));
    let (unfinished, _) = two_range_unit(&data, "u");
    let clock = TestClock::frozen();
    let worker = launch_stopping(
        &data,
        TWO_RANGES,
        &feed_yaml(&mq, &url, Duration::from_secs(300), ""),
        &clock,
        |sink| sink.enqueue_global(WriteOutcome::ok().held()),
    );
    publish(&*worker.feed, finished);
    wait_until(HANG, "the finished unit's write is held", || {
        worker.script.held_writes() == 1
    });
    publish(&*worker.feed, unfinished);
    wait_until(HANG, "the unfinished unit is received", || {
        worker.recording.deliveries().len() == 2
    });
    worker.shutdown.trigger();
    wait_until(HANG, "the stop begins", || {
        worker.recording.stop_receiving_calls() == 1
    });
    clock.advance(DRAIN_TIMEOUT - STOP_RESERVE);
    let receipt = worker.recording.receipts()[1];
    wait_until(HANG, "the unfinished unit is handed back", || {
        worker.recording.handed_back() == [receipt]
    });
    worker.script.release_writes();
    let report = worker.run.wait_exit(HANG).expect("the run exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    wait_for_value(
        HANG,
        "the unfinished unit is visible and the finished one deleted",
        || mq.approximate_counts(path_of(&url)),
        |counts| *counts == Ok((1, 0)),
    )
    .expect("the wait ends on a read");
}

/// Pins that startup refuses a `checkpoint.drain_timeout` within the stop's
/// reserve on the SQS feed, naming the key and the feed.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_drain_timeout_within_the_stop_reserve() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "reserve");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let worker = launch_customized(
        &data,
        "",
        &feed_yaml(&mq, &url, VISIBILITY, ""),
        |_| {},
        |source| source,
        "{ interval: 100ms, drain_timeout: 5s }",
        None,
    );
    let e = worker
        .run
        .wait_exit(HANG)
        .expect("the run exits")
        .unwrap_err();
    let message = e.to_string();
    assert!(
        message.contains("checkpoint.drain_timeout") && message.contains("`sqs`"),
        "{message}"
    );
}

/// Pins that a failed unit is made visible at once: at a 300 s visibility,
/// it is received again as its second delivery, long before the visibility
/// would return it.
#[test]
#[ignore = "requires Docker"]
fn a_failed_unit_is_set_visible_at_once() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "failed");
    let section = loaded_feed(&feed_yaml(&mq, &url, Duration::from_secs(300), ""));
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let feed = connect_section(&section, io.handle()).unwrap();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    publish(&feed, Unit::new("f", "a unit to fail"));

    // A receive that finds nothing parks until the feed signals, so the
    // wait reads again once a delivery is ready.
    let take = |what: &str| {
        wait_for_value(
            HANG,
            what,
            || {
                let got = feed.receive(1).unwrap();
                if got.is_empty() {
                    park.park(Duration::from_millis(100));
                }
                got
            },
            |got| !got.is_empty(),
        )
        .into_iter()
        .next()
        .expect("the wait ends on a delivery")
    };
    let first = take("the first delivery");
    assert_eq!(first.deliveries, 1);
    feed.fail(first.receipt, "test").unwrap();
    let again = take("the failed unit again");
    assert_eq!(again.unit.id, "f");
    assert_eq!(again.deliveries, 2);
    feed.acknowledge(again.receipt).unwrap();
    drop(feed);
    io.shutdown_timeout(Duration::from_secs(2));
}

/// Pins that the feed finds every entry of a full batch in SQS's reply: a
/// close that hands back ten units in one call is confirmed, and all ten are
/// visible again. An entry it did not find would reject the close.
#[test]
#[ignore = "requires Docker"]
fn a_close_that_hands_back_a_full_batch_is_confirmed() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "batch");
    let section = loaded_feed(&feed_yaml(&mq, &url, Duration::from_secs(300), ""));
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let feed = connect_section(&section, io.handle()).unwrap();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..10 {
        publish(&feed, Unit::new(format!("u{i}"), "a unit to hand back"));
    }
    let mut held = 0;
    wait_until(HANG, "all ten units are held", || {
        let got = feed.receive(10).unwrap().len();
        if got == 0 {
            park.park(Duration::from_millis(100));
        }
        held += got;
        held == 10
    });
    let mut closed = feed.close(HANG).expect("the feed has units to hand back");
    let outcome = wait_for_value(
        HANG,
        "the close settles",
        || closed.try_outcome(),
        Option::is_some,
    );
    assert!(matches!(outcome, Some(Ok(()))), "{outcome:?}");
    assert_eq!(queue_counts(&mq, path_of(&url)), (10, 0));
    drop(feed);
    io.shutdown_timeout(Duration::from_secs(2));
}

/// Connect a feed to `queue_url` at the default visibility, on a runtime of
/// its own, and stop it again.
fn connect(mq: &ElasticMq, queue_url: &str) -> Result<(), ConnectError> {
    let section = loaded_feed(&feed_yaml(mq, queue_url, Duration::from_secs(60), ""));
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let connected = connect_section(&section, io.handle()).map(drop);
    io.shutdown_timeout(Duration::from_secs(2));
    connected
}

/// Pins that `connect` refuses a queue with no redrive policy, since a unit
/// that keeps failing would then be received forever.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_queue_with_no_redrive_policy() {
    let mq = ElasticMq::start().unwrap();
    let queue = mq.create_queue("no-redrive").unwrap();
    let url = format!("{}{queue}", mq.endpoint());
    match connect(&mq, &url) {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(message.contains("redrive"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins that `connect` refuses a queue whose redrive policy names a
/// dead-letter queue it cannot read. ElasticMQ answers the read of a deleted
/// queue with the bare `QueueDoesNotExist` code, which the SDK leaves
/// untyped.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_an_unreadable_dead_letter_queue() {
    let mq = ElasticMq::start().unwrap();
    let dead = mq.create_queue("lost-dlq").unwrap();
    let arn = queue_arn(&mq, &dead);
    let policy = format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"5"}}"#);
    let queue = mq
        .create_queue_with_attributes("lost", &[("RedrivePolicy", &policy)])
        .unwrap();
    mq.delete_queue(&dead).unwrap();
    let url = format!("{}{queue}", mq.endpoint());
    match connect(&mq, &url) {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains("cannot read the dead-letter queue"),
                "{message}"
            );
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins the fields of the line connecting logs: the queue's default
/// visibility timeout, both retentions, `maxReceiveCount`, the dead-letter
/// queue's ARN and a message an earlier job left in it.
#[test]
#[ignore = "requires Docker"]
fn connecting_logs_what_the_startup_checks_read() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "logged");
    mq.send_message(&format!("{}-dlq", path_of(&url)), "left by an earlier job")
        .unwrap();
    let mut connected = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        connected = Some(connect(&mq, &url));
    });
    connected.unwrap().unwrap();
    let line = lines
        .iter()
        .find(|l| l.contains("the SQS feed is connected"))
        .unwrap_or_else(|| panic!("no connect line: {lines:#?}"));
    for field in [
        "queue_visibility_timeout",
        "max_receive_count",
        "dead_letter_queue",
        "dead_letter_retention_seconds",
        "-logged-dlq",
        "dead_letter_visible=1",
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
    // `retention_seconds` and `dead_letter_retention_seconds`.
    assert_eq!(line.matches("retention_seconds").count(), 2, "{line}");
}

/// Steps in the default five-minute settling window.
const STEPS: usize = 20;

/// The `feed:` section of a bounded job at a `file://` location under
/// `dir`, outside the data prefix.
fn bounded_yaml(mq: &ElasticMq, url: &str, dir: &tempfile::TempDir) -> (String, PathBuf) {
    let jobs = dir.path().join("jobs");
    let extra = format!("  location: \"file://{}/\"\n", jobs.display());
    (feed_yaml(mq, url, VISIBILITY, &extra), jobs)
}

/// Run the job's lister once: publish a unit per object under `data` to
/// the queue and write the fingerprint and the end marker at the location.
fn list_once(data: &Path, feed_section: &str) {
    let config =
        PipelineConfig::from_str(&pipeline_yaml(data, "", feed_section, CHECKPOINT)).unwrap();
    let section = config.feed.clone().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let feed = connect_section(&section, rt.handle()).unwrap();
    S3Source::from_component_config(
        &config.source,
        rt.handle(),
        JsonFormat::default().framer_factory(1 << 20),
    )
    .unwrap()
    .list_once(&section, Arc::new(feed))
    .unwrap();
}

/// Launch a bounded worker whose end check runs on `clock`.
fn launch_bounded(data: &Path, feed_section: &str, clock: &Arc<IoTestClock>) -> Worker {
    let clock = Arc::clone(clock);
    launch_customized(
        data,
        "",
        feed_section,
        |_| {},
        move |source| source.with_io_clock(clock),
        CHECKPOINT,
        None,
    )
}

/// Wait until the worker has read the queue's depth `n` times, the startup
/// probe included.
fn wait_for_reads(worker: &Worker, n: usize) {
    wait_until(HANG, &format!("{n} depth reads"), || {
        worker.recording.read_depth_calls() >= n
    });
}

/// Advance `steps` steps, the worker reading the queue's depth after each.
///
/// # Panics
///
/// When the worker exits, naming the state it reported.
fn step_reads(worker: &Worker, clock: &IoTestClock, steps: usize) {
    for _ in 0..steps {
        if let Some(report) = worker.step_to_read(clock) {
            panic!("the job ended while held open: {:?}", report.state);
        }
    }
}

fn running(worker: &Worker) -> bool {
    worker.run.wait_exit(Duration::ZERO).is_none()
}

/// Pins that a bounded job on SQS waits for its lister's end marker: with
/// the marker gone the worker reads its unit and keeps running, taking no
/// depth read, and once the marker is back it ends `Completed` one window of
/// empty reads later.
#[test]
#[ignore = "requires Docker"]
fn a_bounded_job_waits_for_the_end_marker() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "marker");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("m", 2);
    let _unit = stage(&data, "m.ndjson", &rows);
    let (section, jobs) = bounded_yaml(&mq, &url, &dir);
    list_once(&data, &section);
    let end = jobs.join("end");
    let marker = std::fs::read(&end).expect("the lister wrote the end marker");
    std::fs::remove_file(&end).unwrap();

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(&data, &section, &clock);
    wait_for_value(
        HANG,
        "the unit is read and deleted",
        || {
            let all = written(&worker.script) == sorted(rows.clone());
            mq.approximate_counts(path_of(&url))
                .map(|counts| (all, counts))
        },
        |read| *read == Ok((true, (0, 0))),
    )
    .expect("the wait ends on a read");
    let probe = 1;
    clock.advance(STEP * STEPS as u32);
    assert!(running(&worker), "no marker, no end");
    assert_eq!(
        worker.recording.read_depth_calls(),
        probe,
        "no window opened"
    );

    std::fs::write(&end, marker).unwrap();
    clock.advance(STEP);
    wait_for_reads(&worker, probe + 1);
    step_reads(&worker, &clock, STEPS - 1);
    assert!(running(&worker), "one step short of the window");
    clock.advance(STEP);
    let report = worker.run.wait_exit(HANG).expect("the run exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.exit_code(), 0);
    assert_eq!(
        worker.recording.read_depth_calls(),
        probe + 1 + STEPS,
        "one read opens the window and one follows each step"
    );
}

/// Pins that a unit SQS moved to the dead-letter queue ends a bounded job
/// `Stalled`: once the queue reads empty over the window, the dead-letter
/// queue's count fails the run with exit code 1, naming it.
#[test]
#[ignore = "requires Docker"]
fn a_dead_lettered_unit_ends_the_job_stalled() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "stalled");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let _unit = stage(&data, "gone.ndjson", &recs("g", 1));
    let (section, _jobs) = bounded_yaml(&mq, &url, &dir);
    list_once(&data, &section);
    // The unit now names an object that is gone, so every read fails it.
    std::fs::remove_file(data.join("gone.ndjson")).unwrap();

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(&data, &section, &clock);
    let dead = format!("{}-dlq", path_of(&url));
    wait_for_value(
        HANG,
        "the unit moves to the dead-letter queue",
        || {
            Ok::<_, String>((
                mq.approximate_counts(&dead)?,
                mq.approximate_counts(path_of(&url))?,
            ))
        },
        |read| *read == Ok(((1, 0), (0, 0))),
    )
    .expect("the wait ends on a read");
    // The worker reads the queue each step while the unit is held, so the
    // window opens on whichever read finds it empty.
    let first = worker.recording.read_depth_calls();
    let report = loop {
        let reads = worker.recording.read_depth_calls();
        if let Some(report) = worker.step_to_read(&clock) {
            break report;
        }
        assert!(reads < first + 4 * STEPS, "the job never ended");
    };
    assert_stalled(&report, &["stalled-dlq", "1 visible"]);
}

/// Pins that an idle worker stays to the end: while a stopped peer holds
/// the job's last unit the worker keeps reading the queue past a whole
/// window, reads the unit when SQS delivers it again, and ends `Completed`
/// one window after the queue reads empty.
#[test]
#[ignore = "requires Docker"]
fn an_idle_worker_reads_a_unit_redelivered_after_its_owner_dies() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "owner");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("o", 2);
    let _unit = stage(&data, "o.ndjson", &rows);
    let (section, _jobs) = bounded_yaml(&mq, &url, &dir);
    list_once(&data, &section);

    // The owner takes the unit and stops as a crashed worker would.
    let config = PipelineConfig::from_str(&pipeline_yaml(&data, "", &section, CHECKPOINT)).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let owner = connect_section(config.feed.as_ref().unwrap(), rt.handle()).unwrap();
    let (waker, park) = wake_channel();
    owner.set_waker(waker);
    let mut taken = Vec::new();
    wait_until(HANG, "the owner takes the unit", || {
        taken.extend(owner.receive(1).unwrap());
        park.park(Duration::from_millis(100));
        !taken.is_empty()
    });
    owner.abandon();

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(&data, &section, &clock);
    wait_for_reads(&worker, 2);
    step_reads(&worker, &clock, STEPS);
    let reads = worker.recording.read_depth_calls();
    assert!(
        running(&worker),
        "the worker stands by while a peer holds a unit"
    );
    wait_for_value(
        HANG,
        "the unit is delivered again and read",
        || {
            let read = worker.recording.deliveries().contains(&2)
                && written(&worker.script) == sorted(rows.clone());
            mq.approximate_counts(path_of(&url))
                .map(|counts| (read, counts))
        },
        |read| *read == Ok((true, (0, 0))),
    )
    .expect("the wait ends on a read");
    let report = loop {
        let now = worker.recording.read_depth_calls();
        if let Some(report) = worker.step_to_read(&clock) {
            break report;
        }
        assert!(now < reads + 4 * STEPS, "the job never ended");
    };
    assert_eq!(report.state, ExitState::Completed);
}

/// Pins that a delayed message keeps a bounded job running: the queue's
/// delayed count holds the window open past a whole window.
#[test]
#[ignore = "requires Docker"]
fn a_delayed_unit_keeps_the_job_running() {
    let mq = ElasticMq::start().unwrap();
    let url = queue_with_dead_letter(&mq, "delayed");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let (section, _jobs) = bounded_yaml(&mq, &url, &dir);
    list_once(&data, &section);
    mq.send_delayed(path_of(&url), "later", Duration::from_secs(900))
        .unwrap();

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(&data, &section, &clock);
    wait_for_reads(&worker, 2);
    step_reads(&worker, &clock, STEPS + 2);
    assert!(running(&worker), "a delayed unit holds the window open");
    assert_eq!(worker.stop(), ExitState::Completed);
}
