//! The end of a bounded feed job: [`JobEnd`] drives the feed's
//! [`EndCheck`] from the unit reader's idle polls.
//!
//! A job with a job location ends on its lister run's end marker, read at
//! the start and the end of a settling window over which the feed reads
//! empty. A solo run on the in-process feed the runtime built ends once its
//! lister has finished and the feed reads empty, with no window. Either way
//! the feed's dead-letter destination then decides between a completed and a
//! stalled job. A run on an in-process feed that code seeded has no lister and
//! ends once the feed reads empty; its dead letters are logged and do not
//! stall it, since the code that seeded the feed reads them from it. Every
//! read runs on the I/O runtime or the feed's own task,
//! and the reader only checks its outcome, so no poll waits on it.

use crate::source::location::{Location, read_end};
use object_store::ObjectStore;
use spate_core::clock::tokio::SharedClock;
use spate_core::error::{ErrorClass, SourceError};
use spate_core::feed::{
    DepthOf, DepthReading, EndAction, EndCheck, EndOutcome, Feed, FeedWaker, MarkerRead,
};
use spate_core::source::StopSignal;
use spate_core::task::{self, TaskHandle};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// What tells a job that its lister has finished.
pub(crate) enum Finish {
    /// The end marker at a job location, read by every worker.
    Marker {
        store: Arc<dyn ObjectStore>,
        location: Location,
        window: Duration,
    },
    /// The solo run's own lister, which reports its completion here.
    Solo { finished: bool },
    /// No lister: code seeded the in-process feed with the run's whole input.
    Seeded,
}

/// The answer of one end-marker read.
type MarkerAnswer = oneshot::Receiver<Result<Option<String>, SourceError>>;

/// The end check of one bounded job, held by its unit reader.
pub(crate) struct JobEnd {
    finish: Finish,
    /// Built at the first idle poll that may start it: at once on a job
    /// location or a seeded feed, after the lister has finished on a solo
    /// run.
    check: Option<EndCheck>,
    clock: SharedClock,
    handle: tokio::runtime::Handle,
    stop: StopSignal,
    /// Signalled when a marker read finishes, so the reader's park ends.
    waker: Option<FeedWaker>,
    /// The marker read's task, aborted when dropped, and its answer, sent
    /// before the task signals the waker.
    marker_read: Option<(TaskHandle<()>, MarkerAnswer)>,
    depth_read: Option<DepthReading>,
    /// What the last depth read asked for, so a failure names it.
    depth_of: Option<DepthOf>,
    /// When the check's next read falls due, so the reader's park ends by
    /// then. `None` while a read is outstanding or the reader holds work.
    due: Option<Instant>,
    /// The check's closing receive took nothing, so until it ends only the
    /// reader's own receives watch the feed.
    closed: bool,
}

impl JobEnd {
    pub(crate) fn new(
        finish: Finish,
        clock: SharedClock,
        handle: tokio::runtime::Handle,
        stop: StopSignal,
    ) -> JobEnd {
        JobEnd {
            finish,
            check: None,
            clock,
            handle,
            stop,
            waker: None,
            marker_read: None,
            depth_read: None,
            depth_of: None,
            due: None,
            closed: false,
        }
    }

    /// The longest the reader may park: `timeout`, cut short at the check's
    /// next read.
    pub(crate) fn park_within(&self, timeout: Duration) -> Duration {
        self.due.map_or(timeout, |due| {
            timeout.min(due.saturating_duration_since(self.clock.now().into_std()))
        })
    }

    /// Hand over the waker a finished marker read signals.
    pub(crate) fn set_waker(&mut self, waker: FeedWaker) {
        self.waker = Some(waker);
    }

    /// Record that the solo run's lister has listed and published the whole
    /// prefix.
    pub(crate) fn lister_finished(&mut self) {
        if let Finish::Solo { finished } = &mut self.finish {
            *finished = true;
        }
    }

    /// The reader holds work: send the check back to its opening read, and
    /// drop any read outstanding, as `EndCheck::restart` asks. A marker read
    /// still running is aborted.
    pub(crate) fn busy(&mut self) {
        self.due = None;
        self.closed = false;
        if let Some(check) = &mut self.check {
            check.restart(self.clock.now().into_std());
            self.marker_read = None;
            self.depth_read = None;
        }
    }

    /// A receive of the reader's own failed and may succeed later. Past the
    /// closing receive it restarts the check, since no read of the feed
    /// follows that could find a unit the receive missed.
    pub(crate) fn receive_failed(&mut self) {
        if self.closed {
            self.busy();
        }
    }

    /// What ends here, for a log line: a seeded run is no bounded job.
    pub(crate) fn subject(&self) -> &'static str {
        match self.finish {
            Finish::Marker { .. } | Finish::Solo { .. } => "the bounded job",
            Finish::Seeded => "the seeded run",
        }
    }

    /// Whether code seeded the run's feed, so the run has no restart.
    pub(crate) fn seeded(&self) -> bool {
        matches!(self.finish, Finish::Seeded)
    }

    /// Whether the check ended the job stalled.
    pub(crate) fn stalled(&self) -> bool {
        matches!(
            self.check.as_ref().and_then(EndCheck::outcome),
            Some(EndOutcome::Stalled(_))
        )
    }

    /// Advance the check on an idle poll, the reader holding no work.
    /// `receive` receives once and returns how many units it took, or `None`
    /// when the receive failed and may succeed later. Returns `true` once the
    /// job has completed.
    ///
    /// # Errors
    ///
    /// Fatal when the dead-letter destination holds units (the job is
    /// stalled) on any feed but a seeded one, when the feed reports no depth, on a fatal feed or marker
    /// read error, and as `receive` returns.
    pub(crate) fn idle(
        &mut self,
        feed: &dyn Feed,
        mut receive: impl FnMut() -> Result<Option<usize>, SourceError>,
    ) -> Result<bool, SourceError> {
        self.due = None;
        if self.stop.is_set() {
            return Ok(false);
        }
        let now = self.clock.now().into_std();
        if self.check.is_none() {
            self.check = Some(match &self.finish {
                Finish::Marker { window, .. } => EndCheck::windowed(*window, now),
                Finish::Solo { finished: true } | Finish::Seeded => EndCheck::exact(now),
                Finish::Solo { finished: false } => return Ok(false),
            });
        }
        let Some(check) = &mut self.check else {
            return Ok(false);
        };
        if let Some((_, answer)) = &mut self.marker_read
            && let Some(outcome) = match answer.try_recv() {
                Ok(outcome) => Some(Some(outcome)),
                Err(oneshot::error::TryRecvError::Empty) => None,
                Err(oneshot::error::TryRecvError::Closed) => Some(None),
            }
        {
            self.marker_read = None;
            let read = match outcome {
                Some(Ok(Some(run))) => MarkerRead::Present(run),
                Some(Ok(None)) => MarkerRead::Absent,
                Some(Err(e)) if e.class() == ErrorClass::Retryable => {
                    tracing::warn!(error = %spate_core::error::chain(&e), "reading the end marker failed; reading it again");
                    MarkerRead::Failed
                }
                Some(Err(e)) => return Err(e),
                None => {
                    tracing::warn!("the end marker read ended unanswered; reading it again");
                    MarkerRead::Failed
                }
            };
            check.marker_read(now, read);
        }
        if let Some(reading) = &mut self.depth_read
            && let Some(outcome) = reading.try_outcome()
        {
            self.depth_read = None;
            check.depth_read(now, outcome);
        }
        loop {
            match check.next(now) {
                EndAction::ReadMarker => {
                    let Finish::Marker {
                        store, location, ..
                    } = &self.finish
                    else {
                        unreachable!("an exact check reads no marker");
                    };
                    let store = Arc::clone(store);
                    let location = location.clone();
                    let waker = self.waker.clone();
                    let (answer, answered) = oneshot::channel();
                    // The answer is sent before the wake, so the poll the
                    // wake starts finds it.
                    let read = task::spawn_on(
                        "s3-end-marker-read",
                        async move {
                            let _ = answer.send(read_end(store.as_ref(), &location).await);
                            if let Some(waker) = waker {
                                waker.wake();
                            }
                        },
                        &self.handle,
                    );
                    self.marker_read = Some((read, answered));
                }
                EndAction::ReadDepth(of) => {
                    self.depth_of = Some(of);
                    let Some(mut reading) = feed.read_depth(of) else {
                        return Err(no_depth(feed));
                    };
                    match reading.try_outcome() {
                        Some(outcome) => check.depth_read(now, outcome),
                        None => self.depth_read = Some(reading),
                    }
                }
                EndAction::Receive => {
                    // A receive that failed did not find the feed empty.
                    let took = receive()?.is_none_or(|took| took > 0);
                    check.received(now, took);
                    if took {
                        return Ok(false);
                    }
                    self.closed = true;
                }
                EndAction::Ended(EndOutcome::Completed) => {
                    tracing::info!(
                        "{} has read all of its work and its dead-letter destination is \
                         empty; ending the run",
                        self.subject()
                    );
                    return Ok(true);
                }
                EndAction::Ended(EndOutcome::Stalled(depth)) => {
                    // A solo run's dead letters leave with the process, and
                    // its re-run lists the whole prefix again.
                    let next = match self.finish {
                        Finish::Marker { .. } => "copy them into a re-run's feed",
                        Finish::Solo { .. } => "run the job again",
                        // The code that seeded the feed still holds it.
                        Finish::Seeded => {
                            tracing::warn!(
                                "the seeded feed has no unit left to read and its dead-letter \
                                 destination holds units ({depth}); ending the run, and the \
                                 code that seeded the feed reads them from it"
                            );
                            return Ok(true);
                        }
                    };
                    return Err(SourceError::fatal(format!(
                        "bounded feed job stalled: the dead-letter destination holds units \
                             ({depth}); fix their cause, then {next}"
                    )));
                }
                EndAction::Ended(EndOutcome::Failed(e)) => {
                    return Err(SourceError::fatal(
                        if self.depth_of == Some(DepthOf::DeadLetters) {
                            "reading the depth of the feed's dead-letter destination"
                        } else {
                            "reading the feed's depth"
                        },
                    )
                    .with_source(e));
                }
                EndAction::Wait(due) => {
                    self.due = due;
                    return Ok(false);
                }
                // `EndAction` is non-exhaustive.
                _ => return Ok(false),
            }
        }
    }
}

/// The error a feed that cannot count gives a bounded job.
pub(crate) fn no_depth(feed: &dyn Feed) -> SourceError {
    SourceError::fatal(format!(
        "the `{}` feed reports no depth, so a bounded job on it cannot tell when its work \
             is done; use a feed that counts its units, or run the job without `location`",
        feed.component_type()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::testutil;
    use spate_core::clock::tokio::TestClock;
    use spate_core::feed::wake_channel;
    use std::cell::Cell;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    fn solo(rt: &tokio::runtime::Runtime) -> JobEnd {
        let mut end = JobEnd::new(
            Finish::Solo { finished: true },
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        end.lister_finished();
        end
    }

    /// Pins the closing receive: a unit it takes restarts the check and
    /// ends the poll after one receive, and a receive that takes nothing lets
    /// the job complete.
    #[test]
    fn a_closing_receive_that_takes_a_unit_restarts_the_check() {
        let rt = runtime();
        let (feed, _script) = spate_test::scripted_feed();
        let mut end = solo(&rt);
        let receives = Cell::new(0);
        let took_one = end.idle(&feed, || {
            receives.set(receives.get() + 1);
            Ok(Some(1))
        });
        assert!(
            !took_one.unwrap(),
            "completed though the receive took a unit"
        );
        assert_eq!(receives.get(), 1, "one receive per poll");
        let took_none = end.idle(&feed, || {
            receives.set(receives.get() + 1);
            Ok(Some(0))
        });
        assert!(took_none.unwrap(), "an empty receive lets the job complete");
        assert_eq!(receives.get(), 2);
    }

    /// Pins that a seeded check ends the job over a dead letter and logs the
    /// dead-letter destination's depth, where every other check fails the
    /// run as stalled.
    #[test]
    fn a_seeded_check_completes_over_dead_letters_and_logs_their_count() {
        let rt = runtime();
        let (feed, script) = spate_test::scripted_feed();
        let receipt = script.deliver(spate_core::feed::Unit::new("a", b"a".to_vec()));
        script.dead_letter(receipt);
        let mut end = JobEnd::new(
            Finish::Seeded,
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        let mut ended = None;
        let logs = spate_test::capture_logs(tracing::Level::WARN, || {
            ended = Some(end.idle(&feed, || Ok(Some(0))));
        });
        assert!(ended.unwrap().unwrap(), "the seeded job did not end");
        let lines: Vec<&str> = logs
            .iter()
            .filter_map(|l| l.find("the seeded feed").map(|at| &l[at..]))
            .collect();
        assert_eq!(
            lines,
            vec![
                "the seeded feed has no unit left to read and its dead-letter destination \
                 holds units (the scripted dead-letter destination: 1 visible, 0 delayed, 0 in \
                 flight, 0 unsent); ending the run, and the code that seeded the feed reads \
                 them from it"
            ],
            "{logs:#?}"
        );

        let mut solo = solo(&rt);
        let err = solo.idle(&feed, || Ok(Some(0))).unwrap_err().to_string();
        assert!(err.contains("bounded feed job stalled"), "{err}");
    }

    /// Pins that the line logged at a clean end names a seeded run as one,
    /// and any other job as a bounded job.
    #[test]
    fn the_end_line_names_a_seeded_run() {
        let rt = runtime();
        let ended = |mut end: JobEnd| {
            let (feed, _script) = spate_test::scripted_feed();
            let logs = spate_test::capture_logs(tracing::Level::INFO, || {
                assert!(end.idle(&feed, || Ok(Some(0))).unwrap());
            });
            logs.iter()
                .filter_map(|l| l.find("the ").map(|at| l[at..].to_owned()))
                .collect::<Vec<_>>()
        };
        let seeded = JobEnd::new(
            Finish::Seeded,
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        assert_eq!(
            ended(seeded),
            vec![
                "the seeded run has read all of its work and its dead-letter destination is \
                 empty; ending the run"
            ]
        );
        assert_eq!(
            ended(solo(&rt)),
            vec![
                "the bounded job has read all of its work and its dead-letter destination is \
                 empty; ending the run"
            ]
        );
    }

    /// Pins that a marker read signals the reader's waker when it finishes,
    /// so a reader parked on the feed reads the answer without waiting out
    /// its poll timeout.
    #[test]
    fn a_finished_marker_read_wakes_the_reader() {
        let rt = runtime();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
        let mut end = JobEnd::new(
            Finish::Marker {
                store,
                location,
                window: Duration::from_secs(60),
            },
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        let (waker, park) = wake_channel();
        end.set_waker(waker);
        let (feed, _script) = spate_test::scripted_feed();
        assert!(!end.idle(&feed, || Ok(Some(0))).unwrap());
        assert!(
            park.park(Duration::from_secs(30)),
            "the marker read did not wake the reader"
        );
    }

    /// Pins that the poll a marker read's wake starts finds the read's
    /// answer and reads the feed, and that the reader then parks no later
    /// than the check's next read until it holds work.
    #[test]
    fn the_poll_a_marker_read_wakes_reads_its_answer() {
        use object_store::ObjectStoreExt as _;
        let rt = runtime();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
        rt.block_on(store.put(
            &location.end(),
            b"run=0123456789abcdef0123456789abcdef\n".to_vec().into(),
        ))
        .unwrap();
        let mut end = JobEnd::new(
            Finish::Marker {
                store,
                location,
                window: Duration::from_secs(60),
            },
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        let (waker, park) = wake_channel();
        end.set_waker(waker);
        let (feed, script) = spate_test::scripted_feed();
        assert!(!end.idle(&feed, || Ok(Some(0))).unwrap());
        assert!(
            park.park(Duration::from_secs(30)),
            "the marker read finishes"
        );
        assert!(!end.idle(&feed, || Ok(Some(0))).unwrap());
        assert_eq!(
            script.read_depth_calls(DepthOf::Feed),
            1,
            "the woken poll did not find the marker read's answer"
        );
        let long = Duration::from_secs(60);
        let parked = end.park_within(long);
        assert!(
            parked > Duration::ZERO && parked <= Duration::from_secs(15),
            "{parked:?}"
        );
        end.busy();
        assert_eq!(end.park_within(long), long);
    }

    /// Pins that an end marker read that fails for good, such as a body that
    /// is not a marker, fails the run, where a retryable failure is read
    /// again.
    #[test]
    fn a_fatal_marker_read_fails_the_run() {
        use object_store::ObjectStoreExt as _;
        let rt = runtime();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
        rt.block_on(store.put(&location.end(), b"not a marker".to_vec().into()))
            .unwrap();
        let mut end = JobEnd::new(
            Finish::Marker {
                store,
                location,
                window: Duration::from_secs(60),
            },
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        let (waker, park) = wake_channel();
        end.set_waker(waker);
        let (feed, _script) = spate_test::scripted_feed();
        assert!(!end.idle(&feed, || Ok(Some(0))).unwrap());
        assert!(
            park.park(Duration::from_secs(30)),
            "the marker read finishes"
        );
        let err = end.idle(&feed, || Ok(Some(0))).unwrap_err().to_string();
        assert!(err.contains("not a lister run's end marker"), "{err}");
    }

    /// Pins that `busy` aborts a marker read still in flight: the read's
    /// body never ends, and the task reading it is dropped.
    #[test]
    fn busy_aborts_a_marker_read_in_flight() {
        use futures_util::StreamExt as _;
        use std::sync::atomic::{AtomicBool, Ordering};
        static STARTED: AtomicBool = AtomicBool::new(false);
        static DROPPED: AtomicBool = AtomicBool::new(false);
        struct Dropped;
        impl Drop for Dropped {
            fn drop(&mut self) {
                DROPPED.store(true, Ordering::SeqCst);
            }
        }
        fn hanging_get(
            path: &object_store::path::Path,
        ) -> Option<object_store::Result<object_store::GetResult>> {
            STARTED.store(true, Ordering::SeqCst);
            let guard = Dropped;
            let body = futures_util::stream::poll_fn(move |_| {
                let _ = &guard;
                std::task::Poll::<Option<object_store::Result<bytes::Bytes>>>::Pending
            })
            .boxed();
            let meta = object_store::ObjectMeta {
                location: path.clone(),
                last_modified: chrono::Utc::now(),
                size: 10,
                e_tag: None,
                version: None,
            };
            Some(Ok(object_store::GetResult {
                payload: object_store::GetResultPayload::Stream(body),
                range: 0..meta.size,
                meta,
                attributes: Default::default(),
                extensions: Default::default(),
            }))
        }
        let rt = runtime();
        let store: Arc<dyn ObjectStore> = Arc::new(testutil::HookStore {
            get: Some(hanging_get),
            ..testutil::HookStore::default()
        });
        let location = Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
        let mut end = JobEnd::new(
            Finish::Marker {
                store,
                location,
                window: Duration::from_secs(60),
            },
            TestClock::frozen(),
            rt.handle().clone(),
            StopSignal::default(),
        );
        let (feed, _script) = spate_test::scripted_feed();
        assert!(!end.idle(&feed, || Ok(Some(0))).unwrap());
        spate_test::wait_until(Duration::from_secs(30), "the marker read starts", || {
            STARTED.load(Ordering::SeqCst)
        });
        assert!(!DROPPED.load(Ordering::SeqCst), "the read ended on its own");
        end.busy();
        spate_test::wait_until(
            Duration::from_secs(30),
            "the marker read is aborted",
            || DROPPED.load(Ordering::SeqCst),
        );
    }

    /// Pins that a feed that reports no depth is fatal and is named. Direct,
    /// since `open` fails the run on an error of any class.
    #[test]
    fn no_depth_is_fatal_and_names_the_backend() {
        let (feed, _script) = spate_test::scripted_feed();
        let err = no_depth(&feed);
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            err.reason().contains("`scripted` feed reports no depth"),
            "{err}"
        );
    }
}
